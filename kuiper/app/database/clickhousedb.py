# -*- coding: utf-8 -*-
# ClickHouse database of the parsed artifacts records.
#
# Each case has one table, each record stored as:
#   _id         : record id
#   machine     : machine id (<case>_<machine name>)
#   data_type   : type of the record (parser name, or "tag")
#   ts          : Data.@timestamp
#   Data        : the parsed data as JSON column, used to search, sort, and group by specific field
#   _source     : the record as it is pushed (JSON string), returned as it is on the search results
#   catch_all   : all values of the record lowercased (one value per line), used for search without field name
#   tag_rec     : (tag records only) the id of the tagged record
#   tag_type    : (tag records only) type of the tag
#
# The controllers talk to this class with the same search requests/responses they used with
# Elasticsearch (query_string, sort, from/size, terms aggregations, hits.hits._source, ...),
# the requests are translated here to ClickHouse SQL.

import  json, os
import requests
import sys
import subprocess
import yaml
import re
import uuid
import time

import inspect

from app import logger

from datetime import datetime

from app.database import lucene
from app.database.lucene import sql_str, sql_ident

# get configuration
y = yaml.load( open( 'configuration.yaml' , 'r' ) , Loader=yaml.FullLoader )


if sys.version_info[0] < 3:
    reload(sys)
    sys.setdefaultencoding('utf8')
else:
    unicode = str



# =================================================
#               Helper Function
# =================================================

# ================================ return json in a beautifier
def json_beautifier(js):
    return json.dumps(js, indent=4, sort_keys=True)


# ================================ update json failed
# get a json variable, path, and new value
def json_update_val_by_path(j , p , val):
    try:
        p_l = p.split('.')
        if len(p_l) == 1:
            j[p] = val
            return [True , val]
        k = p_l[0]
        if k not in j.keys():
            return [False, "Key ["+str(k)+"] not in the json"]

        a = json_update_val_by_path( j[k] , '.'.join(p_l[1:]) , val)
        if a[0]:
            return [True , "update"]
        else:
            return a
    except Exception as e:
        return [False , str(e)]

# ================================ update json failed
# get the value of specific
def json_get_val_by_path(j , p):
    try:
        p_l = p.split('.')
        if len(p_l) == 1:
            return [True, j[p] ]
        k = p_l[0]
        if k not in j.keys():
            return [False, "Key ["+str(k)+"] not in the json"]

        return json_get_val_by_path( j[k] , '.'.join(p_l[1:]))
    except Exception as e:
        return [False , str(e)]


# convert any value to unicode string
def to_unicode(v):
    if isinstance(v , unicode):
        return v
    if isinstance(v , bytes):
        return v.decode('utf-8' , 'replace')
    return unicode(v)


# =================================================
#               Database ClickHouse
# =================================================

class CH_Error(Exception):
    # is_data_error: True if the server rejected the request (bad query or bad data),
    #                False if the server could not be reached or the result is unknown
    def __init__(self, message , is_data_error=True):
        Exception.__init__(self, message)
        self.is_data_error = is_data_error


def get_ch():
    conf        = y.get('ClickHouse' , {})
    ip          = os.getenv('CLICKHOUSE_IP'         , conf.get("IP" , '127.0.0.1'))
    port        = os.getenv('CLICKHOUSE_PORT'       , conf.get('PORT' , 8123))
    user        = os.getenv('CLICKHOUSE_USER'       , conf.get('USER' , 'default'))
    password    = os.getenv('CLICKHOUSE_PASSWORD'   , conf.get('PASSWORD' , ''))
    database    = os.getenv('CLICKHOUSE_DB'         , conf.get('DB_NAME' , 'kuiper'))
    return CH_DB( ip , str( port ) , user , password , database)


class CH_DB:

    FIELDS_TABLE    = '_kuiper_fields'  # contain the fields names of each case (case names can not start with "_")
    RECORD_FIELDS   = ['data_path' , 'data_source' , 'data_type' , 'machine' , 'tag_id' , 'tag_type'] # fields of record other than Data
    INSERT_RETRIES  = 3
    MAX_TERMS_ROWS  = 100000    # max number of rows retrieved for nested terms aggregation

    # ================================ initializer
    def __init__(self, ip , port , user='default' , password='' , database='kuiper'):
        self.ip         = ip
        self.port       = port
        self.user       = user
        self.password   = password
        self.database   = database
        self.url        = 'http://' + self.ip + ':' + self.port + '/'

        self.session        = None
        self.session_pid    = None
        self.db_ready       = False
        self.known_fields   = {} # fields already stored on fields table { <case> : set(fields) }


    # =================================================
    #               Connection
    # =================================================

    # ================================ http session
    # each process has its own session (the workers are forked processes)
    def get_session(self):
        if self.session is None or self.session_pid != os.getpid():
            self.session        = requests.Session()
            self.session_pid    = os.getpid()
            self.known_fields   = {}
            self.session.headers.update({
                'X-ClickHouse-User' : self.user,
                'X-ClickHouse-Key'  : self.password
            })
        return self.session

    # ================================ execute request
    # sql: the query
    # data: the data of insert query
    # settings: clickhouse settings of the query
    # stream: if True return the response object to read the results line by line
    def execute(self, sql , data=None , settings=None , stream=False , timeout=600):
        params = {}
        if settings is not None:
            params.update(settings)

        if data is None:
            body = sql.encode('utf-8')
            if not stream:
                params['wait_end_of_query'] = 1 # so the errors returned on the response status
        else:
            params['query'] = sql
            body = data

        try:
            res = self.get_session().post(self.url , params=params , data=body , stream=stream , timeout=(10 , timeout))
        except requests.exceptions.ConnectionError as e:
            raise CH_Error('Failed to connect to ClickHouse: ' + str(e) , is_data_error=False)
        except Exception as e:
            raise CH_Error('ClickHouse request failed: ' + str(e) , is_data_error=False)

        if res.status_code != 200:
            reason = res.text.strip()
            res.close()
            # if the output format is json, the error message is inside the json
            if reason.startswith(u'{'):
                try:
                    reason = json.loads(reason)['exception']
                except Exception as e:
                    pass
            # 5xx without clickhouse exception means the server itself is not healthy
            raise CH_Error(reason , is_data_error=( 'DB::Exception' in reason ))

        return res if stream else res.text


    # ================================ select
    # return the list of rows, each row is list of values
    def select(self, sql , settings=None):
        self.prepare_db()
        s = {'output_format_json_quote_64bit_integers' : 0}
        if settings is not None:
            s.update(settings)
        res = self.execute(sql + ' FORMAT JSONCompact' , settings=s)
        return json.loads(res)['data']


    # ================================ prepare database
    # create the database and the fields table if not exists
    def prepare_db(self):
        if self.db_ready:
            return
        self.execute('CREATE DATABASE IF NOT EXISTS ' + sql_ident(self.database))
        self.execute('CREATE TABLE IF NOT EXISTS ' + self.table(self.FIELDS_TABLE) + ' ( `case` String , `path` String ) ENGINE = ReplacingMergeTree ORDER BY (`case` , `path`)')
        self.db_ready = True


    # ================================ table name
    def table(self, index_name):
        return sql_ident(self.database) + '.' + sql_ident(index_name)


    def case_name(self, index_name):
        index_name = to_unicode(index_name).lower()
        if index_name == '' or index_name.startswith('_') or re.match(u'^[a-z0-9_]+$' , index_name) is None:
            raise CH_Error('Invalid case name [' + index_name + ']')
        return index_name



    # =================================================
    #               Cases tables
    # =================================================

    # ================================ Create Index
    # create new table (case)
    def create_index(self, index_name):
        try:
            self.prepare_db()
            index_name = self.case_name(index_name)
            self.execute('CREATE TABLE IF NOT EXISTS ' + self.table(index_name) + """ (
                    `_id`           String,
                    `machine`       LowCardinality(String),
                    `data_type`     LowCardinality(String),
                    `data_source`   LowCardinality(String),
                    `data_path`     String,
                    `ts`            String,
                    `Data`          JSON,
                    `_source`       String CODEC(ZSTD(1)),
                    `catch_all`     String CODEC(ZSTD(1)),
                    `tag_rec`       String,
                    `tag_type`      LowCardinality(String),
                    `ins`           DateTime64(3) DEFAULT now64(3),
                    `dt_l`          LowCardinality(String) MATERIALIZED lowerUTF8(data_type),
                    `m_l`           LowCardinality(String) MATERIALIZED lowerUTF8(machine),
                    INDEX idx_id _id TYPE bloom_filter(0.01) GRANULARITY 1
                )
                ENGINE = MergeTree
                ORDER BY (dt_l , m_l , ts)""")
            return [ True, index_name]
        except Exception as e:
            return [False , "Error: " + str(e)]

    # ================================ Close index
    # detach the table of the case (not active case)
    def close_index(self, index_name):
        try:
            self.prepare_db()
            index_name = self.case_name(index_name)
            try:
                self.execute('DETACH TABLE ' + self.table(index_name) + ' PERMANENTLY')
            except CH_Error as e:
                if 'UNKNOWN_TABLE' not in str(e):
                    raise
            return [ True, index_name]
        except Exception as e:
            return [False , "Error: " + str(e)]

    # ================================ Open index
    # attach the table of the case
    def open_index(self, index_name):
        try:
            self.prepare_db()
            index_name = self.case_name(index_name)
            try:
                self.execute('ATTACH TABLE ' + self.table(index_name))
            except CH_Error as e:
                if 'TABLE_ALREADY_EXISTS' not in str(e) and 'UNKNOWN_TABLE' not in str(e) and 'doesn\'t exist' not in str(e):
                    raise
            return [ True, index_name]
        except Exception as e:
            return [False , "Error: " + str(e)]

    # ================================ Delete Index
    # delete table (case)
    def delete_index(self , index_name):
        try:
            self.prepare_db()
            index_name = self.case_name(index_name)
            # attach the table if it is detached, to be able to drop it
            self.open_index(index_name)
            self.execute('DROP TABLE IF EXISTS ' + self.table(index_name) + ' SYNC')
            self.execute('DELETE FROM ' + self.table(self.FIELDS_TABLE) + ' WHERE `case` = ' + sql_str(index_name))
            self.known_fields.pop(index_name , None)
            return [True , index_name]
        except Exception as e:
            return [False, "Error: " + str(e)]



    # =================================================
    #               Search
    # =================================================

    # ================================ build the condition
    # get the condition (WHERE) of the request body
    def build_where(self, index_name , body):
        query = body.get('query' , None)
        if query is None or 'match_all' in query:
            return u'1'

        if 'query_string' in query:
            return lucene.translate(query['query_string'].get('query' , '') , lucene.Schema(self.table(index_name)))

        if 'terms' in query and '_id' in query['terms']:
            ids = query['terms']['_id']
            if len(ids) == 0:
                return u'0'
            return u'_id IN (' + u','.join([sql_str(to_unicode(i)) for i in ids]) + u')'

        raise CH_Error('Not supported query: ' + json.dumps(query))


    # ================================ build the sort
    def build_sort(self, index_name , body):
        sort = body.get('sort' , None)
        if sort is None:
            return u''
        if isinstance(sort , dict):
            sort = [sort]

        schema  = lucene.Schema(self.table(index_name))
        order_by= []
        for s in sort:
            for field in s.keys():
                order = s[field]['order'] if isinstance(s[field] , dict) else s[field]
                expr  = schema.value_expr(to_unicode(field))
                if expr is None:
                    continue
                order_by.append(expr + (u' DESC' if to_unicode(order).lower() == u'desc' else u' ASC') + u' NULLS LAST')

        return u' ORDER BY ' + u' , '.join(order_by) if len(order_by) else u''


    # ================================ tags
    # get the tags assigned to the records { <record id> : [<tag id> , <tag type>] }
    def get_tags(self, index_name):
        rows = self.select(u"SELECT tag_rec , argMax(_id , ins) , argMax(tag_type , ins) FROM " + self.table(index_name) + u" WHERE dt_l = 'tag' AND tag_rec != '' GROUP BY tag_rec")
        tags = {}
        for r in rows:
            tags[r[0]] = [r[1] , r[2]]
        return tags


    # ================================ build the record
    # build the record same as the search hit, rec_source is the json string of the record
    def build_hit(self, index_name , rec_id , rec_source , tags , includes=None):
        source = json.loads(rec_source)
        if rec_id in tags:
            source['tag_id']    = tags[rec_id][0]
            source['tag_type']  = tags[rec_id][1]

        # get only the requested fields
        if includes is not None:
            filtered = {}
            for f in includes:
                v = json_get_val_by_path(source , f)
                if not v[0]:
                    continue
                d   = filtered
                p_l = f.split('.')
                for k in p_l[:-1]:
                    if k not in d or not isinstance(d[k] , dict):
                        d[k] = {}
                    d = d[k]
                d[p_l[-1]] = v[1]
            source = filtered

        return {
            '_index'    : index_name,
            '_type'     : '_doc',
            '_id'       : rec_id,
            '_score'    : None,
            '_source'   : source
        }


    def get_includes(self, body):
        if isinstance(body.get('_source' , None) , dict) and body['_source'].get('includes' , None) is not None:
            return body['_source']['includes']
        return None


    # ================================ get records by ids
    # return list of records (hits) on the same order of the ids
    def get_hits_by_ids(self, index_name , ids , includes=None):
        if len(ids) == 0:
            return {}
        rows = self.select(u'SELECT _id , _source FROM ' + self.table(index_name) + u' WHERE _id IN (' + u','.join([sql_str(i) for i in ids]) + u')')
        tags = self.get_tags(index_name) if len(rows) else {}
        hits = {}
        for r in rows:
            hits[r[0]] = self.build_hit(index_name , r[0] , r[1] , tags , includes)
        return hits


    # ================================ terms aggregation
    # parse the terms/multi_terms aggregation and its nested aggregations (terms, top_hits, bucket_sort)
    # return list of levels, the first level is the top terms aggregation
    def parse_terms(self, index_name , agg):
        schema = lucene.Schema(self.table(index_name))
        levels = []
        while agg is not None:
            kind    = 'terms' if 'terms' in agg else 'multi_terms'
            spec    = agg[kind]
            keys    = []
            for f in ([spec] if kind == 'terms' else spec['terms']):
                expr = schema.value_expr(to_unicode(f['field']))
                if expr is None:
                    expr = u'CAST(NULL AS Nullable(String))'
                if 'missing' in f:
                    expr = u'ifNull(' + expr + u' , ' + sql_str(to_unicode(f['missing'])) + u')'
                keys.append({'expr' : expr , 'nullable' : 'missing' not in f})

            order = spec.get('order' , {'_count' : 'desc'})
            level = {
                'kind'      : kind,
                'spec'      : spec,
                'keys'      : keys,
                'size'      : int(spec.get('size' , 10)),
                'order_by'  : list(order.keys())[0],
                'order_desc': to_unicode(list(order.values())[0]).lower() == u'desc',
                'top_hits'  : None, # [<aggregation name> , <number of records>]
                'sort_from' : None, # bucket_sort (paging on the buckets)
                'sort_size' : None,
                'nested'    : None  # name of the nested terms aggregation
            }

            nested = None
            subs   = agg.get('aggs' , agg.get('aggregations' , {}))
            for name in subs.keys():
                sub = subs[name]
                if 'top_hits' in sub:
                    level['top_hits']   = [name , int(sub['top_hits'].get('size' , 3))]
                elif 'bucket_sort' in sub:
                    level['sort_from']  = int(sub['bucket_sort'].get('from' , 0))
                    level['sort_size']  = sub['bucket_sort'].get('size' , None)
                elif 'terms' in sub or 'multi_terms' in sub:
                    level['nested']     = name
                    nested              = sub
                else:
                    raise CH_Error('Not supported aggregation: ' + json.dumps(sub))

            levels.append(level)
            agg = nested
        return levels


    # run the terms aggregation, return the buckets tree of the first level
    # each bucket: { 'key' : <key> , 'doc_count' : <count> , 'ids' : [records ids] , 'buckets' : [nested buckets] }
    # ids_num: number of records ids to collect for each bucket
    def run_terms(self, index_name , where , levels , ids_num=0):
        exprs       = []
        conditions  = [u'(' + where + u')']
        for li in range(len(levels)):
            for k in levels[li]['keys']:
                exprs.append(k['expr'])
                # records that does not have the field are not part of the aggregation
                if li == 0 and k['nullable']:
                    conditions.append(u'(' + k['expr'] + u') IS NOT NULL')

        cols = [e + u' AS k' + str(i) for i , e in enumerate(exprs)]
        sql  = u'SELECT ' + u' , '.join(cols) + u' , count() AS c'
        sql += (u' , groupArray(' + str(int(ids_num)) + u')(_id) AS ids') if ids_num > 0 else u' , [] AS ids'
        sql += u' FROM ' + self.table(index_name) + u' WHERE ' + u' AND '.join(conditions)
        sql += u' GROUP BY ' + u' , '.join([u'k' + str(i) for i in range(len(exprs))])

        if len(levels) == 1:
            keys_order = [u'k' + str(i) for i in range(len(exprs))]
            if levels[0]['order_by'] == '_key':
                sql += u' ORDER BY ' + u' , '.join([k + (u' DESC' if levels[0]['order_desc'] else u' ASC') for k in keys_order])
            else:
                sql += u' ORDER BY c ' + (u'DESC' if levels[0]['order_desc'] else u'ASC') + u' , ' + u' , '.join(keys_order)
            sql += u' LIMIT ' + str(levels[0]['size'])
        else:
            sql += u' ORDER BY c DESC LIMIT ' + str(self.MAX_TERMS_ROWS)

        rows = self.select(sql)
        return self.build_buckets(levels , 0 , 0 , rows , ids_num)


    # build the buckets tree from the result rows
    # col: index of the first key column of the level
    def build_buckets(self, levels , li , col , rows , ids_num):
        level       = levels[li]
        keys_num    = len(level['keys'])
        groups      = {}
        order       = []
        for r in rows:
            key = tuple(r[col : col + keys_num])
            if None in key:
                continue
            if key not in groups:
                groups[key] = []
                order.append(key)
            groups[key].append(r)

        buckets = []
        for key in order:
            g       = groups[key]
            ids     = []
            for r in g:
                if len(ids) >= ids_num:
                    break
                ids.extend(r[-1])
            bucket  = {
                'key'       : key[0] if level['kind'] == 'terms' else list(key),
                'doc_count' : sum([r[-2] for r in g]),
                'ids'       : ids[:ids_num],
                'buckets'   : self.build_buckets(levels , li + 1 , col + keys_num , g , ids_num) if li + 1 < len(levels) else []
            }
            buckets.append(bucket)

        if level['order_by'] == '_key':
            buckets.sort(key=lambda b: b['key'] , reverse=level['order_desc'])
        else:
            buckets.sort(key=lambda b: b['key'])
            buckets.sort(key=lambda b: b['doc_count'] , reverse=level['order_desc'])
        return buckets[:level['size']]


    # get the buckets of the page requested by bucket_sort
    def page_buckets(self, level , buckets):
        if level['sort_from'] is None:
            return buckets
        end = None if level['sort_size'] is None else level['sort_from'] + int(level['sort_size'])
        return buckets[level['sort_from'] : end]


    def collect_buckets_ids(self, levels , li , buckets , ids):
        for b in self.page_buckets(levels[li] , buckets):
            if levels[li]['top_hits'] is not None:
                ids.extend(b['ids'][:levels[li]['top_hits'][1]])
            if levels[li]['nested'] is not None:
                self.collect_buckets_ids(levels , li + 1 , b['buckets'] , ids)


    # build the aggregation result
    def format_buckets(self, levels , li , buckets , hits):
        level   = levels[li]
        res     = []
        for b in self.page_buckets(level , buckets):
            bucket = {
                'key'       : b['key'],
                'doc_count' : b['doc_count']
            }
            if level['kind'] == 'multi_terms':
                bucket['key_as_string'] = u'|'.join(b['key'])

            if level['top_hits'] is not None:
                bucket[level['top_hits'][0]] = {
                    'hits' : {
                        'total'     : {'value' : b['doc_count'] , 'relation' : 'eq'},
                        'max_score' : None,
                        'hits'      : [hits[i] for i in b['ids'][:level['top_hits'][1]] if i in hits]
                    }
                }
            if level['nested'] is not None:
                bucket[level['nested']] = self.format_buckets(levels , li + 1 , b['buckets'] , hits)
            res.append(bucket)

        return {
            'doc_count_error_upper_bound'   : 0,
            'sum_other_doc_count'           : 0,
            'buckets'                       : res
        }


    # ================================ aggregations
    # run the aggregations of the search request
    def run_aggs(self, index_name , where , aggs):
        terms   = {} # { <agg name> : [ <key of the aggregation> , levels ] }
        runs    = {} # { <key of the aggregation> : [ <number of ids> , levels , buckets ] }
        stats   = {}

        for name in aggs.keys():
            agg = aggs[name]
            if 'terms' in agg or 'multi_terms' in agg:
                levels      = self.parse_terms(index_name , agg)
                # same aggregations will be executed only once
                key         = json.dumps([[l['kind'] , l['spec']] for l in levels] , sort_keys=True)
                ids_num     = max([l['top_hits'][1] if l['top_hits'] is not None else 0 for l in levels])
                terms[name] = [key , levels]
                if key not in runs or runs[key][0] < ids_num:
                    runs[key] = [ids_num , levels , None]
            elif 'stats_bucket' in agg:
                stats[name] = agg['stats_bucket']['buckets_path'].split('.')[0]
            else:
                raise CH_Error('Not supported aggregation: ' + json.dumps(agg))

        ids = []
        for key in runs.keys():
            runs[key][2] = self.run_terms(index_name , where , runs[key][1] , runs[key][0])
        for name in terms.keys():
            self.collect_buckets_ids(terms[name][1] , 0 , runs[terms[name][0]][2] , ids)

        hits = self.get_hits_by_ids(index_name , list(set(ids)))

        res = {}
        for name in terms.keys():
            res[name] = self.format_buckets(terms[name][1] , 0 , runs[terms[name][0]][2] , hits)

        for name in stats.keys():
            if stats[name] not in terms:
                raise CH_Error('stats_bucket: aggregation [' + stats[name] + '] not found')
            counts = [b['doc_count'] for b in runs[terms[stats[name]][0]][2]]
            res[name] = {
                'count' : len(counts),
                'min'   : min(counts) if len(counts) else None,
                'max'   : max(counts) if len(counts) else None,
                'avg'   : (float(sum(counts)) / len(counts)) if len(counts) else None,
                'sum'   : float(sum(counts))
            }
        return res


    # ================================ build response
    def build_response(self, total , hits , start_time):
        return {
            'took'      : int((time.time() - start_time) * 1000),
            'timed_out' : False,
            'hits'      : {
                'total'     : {'value' : total , 'relation' : 'eq'},
                'max_score' : None,
                'hits'      : hits
            }
        }


    # ================================ query
    # query the case table, index is the case name, and body is the search request
    # (count and scroll are not used, kept for compatibility)
    def query(self, indexname , body , count=3 , scroll=None):
        try:
            start_time  = time.time()
            indexname   = self.case_name(indexname)
            logger.logger(level=logger.DEBUG , type="clickhouse", message="Query to case ["+indexname+"]", reason=json.dumps(body))

            where       = self.build_where(indexname , body)
            table       = self.table(indexname)
            size        = int(body.get('size' , 10))
            start       = int(body.get('from' , 0))

            total       = self.select(u'SELECT count() FROM ' + table + u' WHERE ' + where)[0][0]
            hits        = []
            if size > 0 and total > start:
                rows = self.select(u'SELECT _id , _source FROM ' + table + u' WHERE ' + where + self.build_sort(indexname , body) + u' LIMIT ' + str(start) + u' , ' + str(size))
                tags = self.get_tags(indexname) if len(rows) else {}
                includes = self.get_includes(body)
                hits = [self.build_hit(indexname , r[0] , r[1] , tags , includes) for r in rows]

            res  = self.build_response(total , hits , start_time)
            aggs = body.get('aggs' , body.get('aggregations' , None))
            if aggs is not None:
                res['aggregations'] = self.run_aggs(indexname , where , aggs)

            return [True, res]

        except lucene.QueryError as e:
            logger.logger(level=logger.WARNING , type="clickhouse", message="Query ["+str(indexname)+"] failed [QueryError]" , reason=str(e))
            return [False, str(e)]
        except CH_Error as e:
            logger.logger(level=logger.ERROR , type="clickhouse", message="Query ["+str(indexname)+"] failed [ClickHouse]" , reason=str(e))
            return [False, str(e)]
        except Exception as e:
            logger.logger(level=logger.ERROR , type="clickhouse", message="Query ["+str(indexname)+"] failed [Exception]" , reason=str(e))
            return [False, str(e)]


    # ================================ bulk query
    # this except index and bodies (list of single body requests)
    def multiqueries(self, index , bodies):
        try:
            if len(bodies) == 0:
                return [True , []]

            start_time  = time.time()
            index       = self.case_name(index)
            responses   = []

            # if only the total number of records requested, then get all of them on single scan of the table
            if all([int(b.get('size' , 10)) == 0 and 'aggs' not in b and 'aggregations' not in b for b in bodies]):
                wheres = [self.build_where(index , b) for b in bodies]
                for i in range(0 , len(wheres) , 50):
                    cols    = [u'countIf(' + w + u')' for w in wheres[i : i + 50]]
                    totals  = self.select(u'SELECT ' + u' , '.join(cols) + u' FROM ' + self.table(index))[0]
                    for t in totals:
                        responses.append(self.build_response(t , [] , start_time))
                return [True , responses]

            for b in bodies:
                res = self.query(index , b)
                if res[0] == False:
                    return res
                responses.append(res[1])
            return [True,  responses]

        except Exception as e:
            logger.logger(level=logger.ERROR , type="clickhouse", message="Multi-queries ["+str(index)+"] failed" , reason=str(e))
            return [False, str(e)]


    # ================================ stream
    # generator returns all the records match the request one by one (used to export the records),
    # the records are streamed from the database, "from" and "size" are ignored
    def stream(self, indexname , body):
        self.prepare_db()
        indexname   = self.case_name(indexname)
        where       = self.build_where(indexname , body)
        includes    = self.get_includes(body)
        tags        = self.get_tags(indexname)
        logger.logger(level=logger.DEBUG , type="clickhouse", message="Stream query to case ["+indexname+"]", reason=json.dumps(body))

        sql = u'SELECT _id , _source FROM ' + self.table(indexname) + u' WHERE ' + where + self.build_sort(indexname , body) + u' FORMAT JSONCompactEachRow'
        res = self.execute(sql , stream=True , timeout=3600)
        try:
            for line in res.iter_lines():
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    raise CH_Error(to_unicode(line))
                yield self.build_hit(indexname , row[0] , row[1] , tags , includes)
        finally:
            res.close()



    # =================================================
    #               Push records
    # =================================================

    # ================================ flatten record data
    # flat:   will contain the fields of the data { "Event.System.Channel" : "Security" , ... }
    # values: will contain list of all values
    def flatten(self, data , prefix , flat , values):
        if isinstance(data , dict):
            for k in data.keys():
                key = to_unicode(k).replace(u'.' , u'_')
                self.flatten(data[k] , prefix + (key if key != u'' else u'_') + u'.' , flat , values)
        elif isinstance(data , (list , tuple)):
            for i in range(len(data)):
                self.flatten(data[i] , prefix + unicode(i) + u'.' , flat , values)
        elif data is not None and prefix != u'':
            v = to_unicode(data)
            flat[prefix[:-1]] = v
            values.append(v)


    # convert all strings on the record to unicode
    def sanitize(self, data):
        if isinstance(data , dict):
            return dict([(to_unicode(k) , self.sanitize(data[k])) for k in data.keys()])
        if isinstance(data , (list , tuple)):
            return [self.sanitize(d) for d in data]
        if isinstance(data , bytes):
            return to_unicode(data)
        if data is None or isinstance(data , (unicode , bool , int , float)):
            return data
        return to_unicode(data)


    # ================================ build the row
    # build the row (json line) of the record to be inserted to the case table
    # return [ <json line> , <list of fields> ]
    def build_row(self, rec_id , d):
        source = {'Data' : d['Data']}
        for f in ['data_source' , 'data_type' , 'data_path' , 'machine']:
            if f in d and d[f] is not None:
                source[f] = d[f]

        try:
            source_json = json.dumps(source)
        except Exception as e:
            # if there is non-utf8 string or not serializable value
            source      = self.sanitize(source)
            source_json = json.dumps(source)

        flat    = {}
        values  = []
        self.flatten(source['Data'] , u'' , flat , values)

        row = {
            '_id'           : rec_id,
            'machine'       : to_unicode(source.get('machine' , u'')),
            'data_type'     : to_unicode(source.get('data_type' , u'')),
            'data_source'   : to_unicode(source.get('data_source' , u'')),
            'data_path'     : to_unicode(source.get('data_path' , u'')),
            'ts'            : flat.get(u'@timestamp' , u''),
            'Data'          : flat,
            '_source'       : source_json,
            'tag_rec'       : u'',
            'tag_type'      : u''
        }
        if row['data_type'] == u'tag':
            row['tag_rec']  = flat.get(u'record_id' , u'')
            row['tag_type'] = flat.get(u'tag_type' , u'')

        for f in ['machine' , 'data_type' , 'data_source' , 'data_path']:
            if row[f] != u'':
                values.append(row[f])
        row['catch_all'] = u'\n' + u'\n'.join([v.lower().replace(u'\n' , u' ') for v in values if v != u'']) + u'\n'

        return [json.dumps(row) , flat.keys()]


    # ================================ insert
    # insert the rows (json lines) to the table, if the server not reachable or busy retry again
    def insert(self, table_name , lines):
        data = u'\n'.join(lines)
        if isinstance(data , unicode):
            data = data.encode('utf-8')
        settings = {
            # small inserts from all workers are collected on the server and written together
            'async_insert'                                      : 1,
            'wait_for_async_insert'                             : 1,
            # keep all values as string
            'input_format_try_infer_dates'                      : 0,
            'input_format_try_infer_datetimes'                  : 0,
            'input_format_json_try_infer_numbers_from_strings'  : 0
        }
        tries = 0
        while True:
            tries += 1
            try:
                self.execute(u'INSERT INTO ' + self.table(table_name) + u' FORMAT JSONEachRow' , data=data , settings=settings)
                return
            except CH_Error as e:
                reason = str(e)
                # retry only if it is known that the rows are not written
                busy            = 'TOO_MANY_PARTS' in reason or 'MEMORY_LIMIT_EXCEEDED' in reason or 'TOO_MANY_SIMULTANEOUS_QUERIES' in reason
                not_connected   = (not e.is_data_error) and ('Max retries exceeded' in reason or 'Connection refused' in reason)
                if (busy or not_connected) and tries < self.INSERT_RETRIES:
                    logger.logger(level=logger.WARNING , type="clickhouse", message="Table ["+table_name+"]: Failed to push the records, retry again" , reason=reason)
                    time.sleep(5 * tries)
                    continue
                if busy:
                    raise CH_Error(reason , is_data_error=False)
                raise


    # insert the rows, if failed because of specific rows then find the failed rows
    # return [ <list of positions of the failed rows> , <error message> ]
    def insert_rows(self, table_name , lines , offset=0):
        try:
            self.insert(table_name , lines)
            return [ [] , None ]
        except CH_Error as e:
            if not e.is_data_error or len(lines) == 1:
                return [ list(range(offset , offset + len(lines))) , str(e) ]
            error = str(e)

        # there is a row not accepted by the database, split the rows to find it
        logger.logger(level=logger.WARNING , type="clickhouse", message="Table ["+table_name+"]: Failed pushing ["+str(len(lines))+"] records, try to find the failed records" , reason=error)
        failed  = []
        step    = max(1 , len(lines) // 16)
        for i in range(0 , len(lines) , step):
            res = self.insert_rows(table_name , lines[i : i + step] , offset + i)
            failed += res[0]
            if res[1] is not None:
                error = res[1]
        return [failed , error]


    # ================================ store the fields names
    # store the new fields names of the case, used to list the fields of the case
    def store_fields(self, case_id , fields):
        if case_id not in self.known_fields:
            self.known_fields[case_id] = set()
        new_fields = fields - self.known_fields[case_id]
        if len(new_fields) == 0:
            return
        try:
            lines = [json.dumps({'case' : case_id , 'path' : f}) for f in new_fields]
            self.execute(u'INSERT INTO ' + self.table(self.FIELDS_TABLE) + u' FORMAT JSONEachRow' , data=u'\n'.join(lines).encode('utf-8') , settings={'async_insert' : 1 , 'wait_for_async_insert' : 1})
            self.known_fields[case_id].update(new_fields)
        except Exception as e:
            logger.logger(level=logger.WARNING , type="clickhouse", message="Case ["+case_id+"]: Failed to store the fields names" , reason=str(e))


    # ================================ push records to clickhouse
    # data: is a list of json data
    # {
    #     "Data":...,
    #     "data_source":...,
    #     "data_type":...,
    #     "data_path"...,
    #     "machine":...  (optional)
    # }
    # return [ <True/False> , <message> , <list of failed records> , <list of ids of the pushed records> ]
    def bulk_queue_push(self, data , case_id , chunk_size=500):
        try:
            self.prepare_db()
            case_id = self.case_name(case_id)
        except Exception as e:
            return [ False, 'Failed to bulk data to ClickHouse: ' + str(e) , data , [] ]

        lines   = []        # rows to be inserted
        records = []        # [ <record id> , <record> ] of each row
        failed  = []        # failed records
        fields  = set()

        for d in data:
            rec_id = str(uuid.uuid4())
            try:
                row = self.build_row(rec_id , d)
            except Exception as e:
                logger.logger(level=logger.WARNING , type="clickhouse", message="Case ["+case_id+"]: Failed to build the record: " , reason=str(e))
                failed.append(d)
                continue
            lines.append(row[0])
            records.append([rec_id , d])
            fields.update(row[1])

        logger.logger(level=logger.DEBUG , type="clickhouse", message="Case ["+case_id+"]: Pushing ["+str(len(lines))+"] records")

        successed = []
        if len(lines):
            res         = self.insert_rows(case_id , lines)
            failed_pos  = set(res[0])
            for i in range(len(records)):
                if i in failed_pos:
                    failed.append(records[i][1])
                else:
                    successed.append(records[i][0])

            if len(successed) == 0:
                logger.logger(level=logger.ERROR , type="clickhouse", message="Case ["+case_id+"]: Failed pushing ["+str(len(lines))+"] records" , reason=res[1])
                return [ False, 'Failed to bulk data to ClickHouse: ' + str(res[1]) , data , [] ]

            if len(failed_pos):
                logger.logger(level=logger.WARNING , type="clickhouse", message="Case ["+case_id+"]: Failed pushing ["+str(len(failed_pos))+"] records" , reason=res[1])

            self.store_fields(case_id , fields)

        logger.logger(level=logger.INFO , type="clickhouse", message="Case ["+case_id+"]: Pushed ["+str(len(successed))+"] records successfully")
        return [ True , "Pushed ["+str(len(successed))+"] records" , failed , successed ]



    # =================================================
    #               Records
    # =================================================

    # ================================ update record
    # the only fields updated on the records are the tag fields (tag_id and tag_type),
    # these fields are not stored on the record, they are taken from the tag record itself (see get_tags),
    # so adding or deleting the tag record is enough
    def update_field(self, data , doc_id , indx):
        return [True , 'updated']

    # ================================ get record
    # get specific record by its id
    def get_record_by_id(self, case_id , record_id):
        try:
            case_id = self.case_name(case_id)
            hits    = self.get_hits_by_ids(case_id , [to_unicode(record_id)])
            if len(hits) == 0:
                return [False, "NotFound: ["+case_id+"] _id["+str(record_id)+"]"]
            res             = list(hits.values())[0]
            res['found']    = True
            return [True, res]
        except Exception as e:
            return [False , str(e)]


    # ================================ Delete record
    # delete records by id
    def del_record_by_id(self, case_id , record_id):
        try:
            case_id     = self.case_name(case_id)
            condition   = u' WHERE _id = ' + sql_str(to_unicode(record_id))
            if self.select(u'SELECT count() FROM ' + self.table(case_id) + condition)[0][0] == 0:
                return [False, "NotFound: ["+case_id+"] _id["+str(record_id)+"]"]
            self.execute(u'DELETE FROM ' + self.table(case_id) + condition)
            return [True , 'deleted']
        except Exception as e:
            return [False , str(e)]

    # ================================ Delete record
    # delete records by query
    def del_record_by_query(self, case_id , query):
        try:
            self.prepare_db()
            case_id = self.case_name(case_id)
            self.execute(u'DELETE FROM ' + self.table(case_id) + u' WHERE ' + self.build_where(case_id , query) , timeout=3600)
            return [True, "Case["+case_id+"]: Deleted " + json.dumps(query)]
        except Exception as e:
            return [False , str(e)]



    # ================================ Get fields mapping
    # return the fields of the case (all fields and its properties)
    def get_mapping_fields(self, case_id):
        try:
            case_id = self.case_name(case_id)
            if self.select(u'EXISTS TABLE ' + self.table(case_id))[0][0] == 0:
                return [False , "Case ["+case_id+"] table not found, or the case is not active"]

            rows        = self.select(u'SELECT DISTINCT `path` FROM ' + self.table(self.FIELDS_TABLE) + u' WHERE `case` = ' + sql_str(case_id))
            fields_list = [{'type' : 'text' , 'field_path' : 'catch_all' , 'fields' : ''}]
            for f in self.RECORD_FIELDS:
                fields_list.append({'type' : 'text' , 'field_path' : f , 'fields' : 'keyword'})
            for r in rows:
                fields_list.append({
                    'type'          : 'date' if r[0] == u'@timestamp' else 'text',
                    'field_path'    : u'Data.' + r[0],
                    'fields'        : '' if r[0] == u'@timestamp' else 'keyword'
                })
            fields_list.sort(key=lambda f: f['field_path'])
            return [True, fields_list]
        except Exception as e:
            return [False , str(e)]


# the name kept as it is since it is used on all controllers
db_es = get_ch()
