# ========================== Descrption
# this script used to collect and push the clickhouse system health
# the health pushed as service "es" with the same structure used before for elasticsearch,
# since it is what the system health page expect
import resources, push_health
import os
import json
import psutil
import requests


def ch_select(url , user , password , sql):
    res = requests.post(url , params={'output_format_json_quote_64bit_integers' : 0} , data=(sql + ' FORMAT JSONCompact').encode('utf-8') , headers={'X-ClickHouse-User' : user , 'X-ClickHouse-Key' : password} , timeout=60)
    if res.status_code != 200:
        raise Exception(res.text)
    return json.loads(res.text)['data']


def get_clickhouse_pid():
    for p in psutil.process_iter():
        try:
            cmdline = p.cmdline()
            if len(cmdline) and 'clickhouse' in cmdline[0] and ('server' in cmdline[0] or 'server' in cmdline[1:2] or '--config-file' in ' '.join(cmdline)):
                return p.pid
        except Exception as e:
            pass
    return None


def get_clickhouse_info(ch_ip , ch_port , ch_user , ch_password , ch_db):
    clickhouse_details = {
        'elasticsearch_ip'      : ch_ip,
        'elasticsearch_port'    : ch_port
    }
    url = 'http://' + ch_ip + ':' + ch_port + '/'

    try:
        server  = ch_select(url , ch_user , ch_password , "SELECT hostName() , version()")[0]
        disks   = ch_select(url , ch_user , ch_password , "SELECT path FROM system.disks")
        tables  = ch_select(url , ch_user , ch_password , "SELECT name , toString(uuid) , ifNull(total_rows , 0) , ifNull(total_bytes , 0) , toString(metadata_modification_time) FROM system.tables WHERE database = '" + ch_db.replace("\\" , "\\\\").replace("'" , "\\'") + "' AND NOT startsWith(name , '_') ORDER BY name")
    except Exception as e:
        clickhouse_details['service_status'] = 'inactive'
        clickhouse_details['error']          = str(e)
        return clickhouse_details

    clickhouse_details['service_status'] = 'active'

    # clickhouse running as single node
    clickhouse_details['nodes'] = {
        'nodes_total'       : 1,
        'nodes_successful'  : 1,
        'nodes_failed'      : 0,
        'nodes_details'     : [{
            'name'          : server[0],
            'host'          : ch_ip,
            'processors'    : {
                'allocated' : psutil.cpu_count(),
                'avaliable' : psutil.cpu_count()
            },
            'pid'           : get_clickhouse_pid(),
            'version'       : server[1],
            'paths'         : {
                'data' : ','.join([d[0] for d in disks]),
                'home' : '/var/lib/clickhouse/',
                'logs' : '/var/log/clickhouse-server/'
            }
        }]
    }

    # each case has one table
    clickhouse_details['indices']   = {}
    clickhouse_details['stats']     = {
        'total_docs' : 0,
        'disk_size'  : 0
    }
    for t in tables:
        clickhouse_details['indices'][t[0]] = {
            'creation_date'         : t[4],
            'uuid'                  : t[1],
            'total_fields_limit'    : None,
            'max_result_window'     : None,
            'total_docs'            : t[2],
            'disk_size'             : t[3]
        }
        clickhouse_details['stats']['total_docs'] += t[2]
        clickhouse_details['stats']['disk_size']  += t[3]

    return clickhouse_details


# the script running on the same container of clickhouse
ip          = "127.0.0.1"
port        = os.getenv('CLICKHOUSE_PORT', "8123")
user        = os.getenv('CLICKHOUSE_USER', "default")
password    = os.getenv('CLICKHOUSE_PASSWORD', "")
db          = os.getenv('CLICKHOUSE_DB', "kuiper")

info        = get_clickhouse_info(ch_ip=ip , ch_port=port , ch_user=user , ch_password=password , ch_db=db)
resources   = resources.get_system_resources(disk_path="/var/lib/clickhouse/")
url_api     = "http://%s:%s" % (os.getenv("FLASK_IP") , os.getenv("FLASK_PORT") )
api_token   = os.getenv("FLASK_API_TOKEN" , "")


push_health.push_kuiper(url_api=url_api ,api_token=api_token , service='es' , health={'resources': resources , 'info': info})
