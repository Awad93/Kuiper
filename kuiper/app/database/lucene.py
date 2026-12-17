# -*- coding: utf-8 -*-
# Translate the Lucene "query_string" syntax used across Kuiper (search bar,
# rules, timeline views) into a ClickHouse WHERE expression.
#
# The semantics follow what the Elasticsearch index used to provide:
#   - the boolean logic of the classic Lucene parser (flat clauses, default operator OR)
#   - every text field analyzed as one lowercased token (keyword tokenizer + lowercase),
#     so "field:value" is a case-insensitive match on the whole value
#   - "<field>.keyword" is a case-sensitive match on the whole value
#   - terms without field are matched against all the values of the record (catch_all)
#
# Works on python 2.7 and python 3.

import re
import sys

if sys.version_info[0] >= 3:
    unicode = str


class QueryError(Exception):
    pass


MUST, SHOULD, MUST_NOT = 'must', 'should', 'must_not'

_WS             = u' \t\r\n\u3000'
_TERM_STOP      = u'()"[]{}^~'          # (unescaped) characters ending a term
_KEYWORD_STOP   = _WS + u'()"[{!/'      # characters allowed directly after AND/OR/NOT


# ================================ SQL helpers
# quote a string as ClickHouse string literal
def sql_str(s):
    return u"'" + s.replace(u'\\', u'\\\\').replace(u"'", u"\\'") + u"'"


# quote identifier (table, column, or json path segment)
def sql_ident(s):
    return u'`' + s.replace(u'\\', u'\\\\').replace(u'`', u'\\`') + u'`'


def _like_escape(s):
    return s.replace(u'\\', u'\\\\').replace(u'%', u'\\%').replace(u'_', u'\\_')


def _re_escape(s):
    return re.sub(u'([^0-9A-Za-z_\\s\u0080-\uffff])', u'\\\\\\1', s).replace(u'\n', u'\\n')


# =================================================
#               Fields
# =================================================
# describes how a field of a record is stored in the ClickHouse table of the case
class Field(object):
    # kind:
    #   text : normal text field, <lower> is lowercased non-null string expression, <exact> is the original value
    #   ts   : the timestamp of the record (ISO string)
    #   id   : record id
    #   tag  : fields of the tag assigned to the record (stored in the tag record itself)
    #   all  : all the values of the record
    def __init__(self, kind, lower=None, exact=None, nullable=None):
        self.kind       = kind
        self.lower      = lower
        self.exact      = exact
        self.nullable   = nullable  # expression that returns NULL if the field is missing (used on sort and group by)


class Schema(object):

    def __init__(self, table):
        self.table = table  # quoted table name, used on sub-queries

    # split the field name to (name, is_keyword)
    def split_keyword(self, name):
        if name.endswith(u'.keyword'):
            return name[:-len(u'.keyword')], True
        return name, False

    def json_path(self, path):
        return u'Data.' + u'.'.join([sql_ident(p) for p in path.split(u'.')]) + u'.:String'

    def get(self, name):
        if name in (u'catch_all', u'*'):
            return Field('all')
        if name == u'_id':
            return Field('id', exact=u'_id', nullable=u'_id')
        if name == u'machine':
            return Field('text', lower=u'm_l', exact=u'machine', nullable=u"nullIf(machine, '')")
        if name == u'data_type':
            return Field('text', lower=u'dt_l', exact=u'data_type', nullable=u"nullIf(data_type, '')")
        if name in (u'data_source', u'data_path'):
            return Field('text', lower=u'lowerUTF8(' + name + u')', exact=name, nullable=u"nullIf(" + name + u", '')")
        if name == u'tag_id':
            return Field('tag', lower=u'lowerUTF8(_id)', exact=u'_id')
        if name == u'tag_type':
            return Field('tag', lower=u'lowerUTF8(tag_type)', exact=u'tag_type')
        if name == u'Data.@timestamp':
            return Field('ts', exact=u'ts', nullable=u"nullIf(ts, '')")
        if name.startswith(u'Data.') and len(name) > 5 and u'..' not in name and not name.endswith(u'.'):
            path = self.json_path(name[5:])
            return Field('text', lower=u"lowerUTF8(ifNull(" + path + u", ''))", exact=u"ifNull(" + path + u", '')", nullable=path)
        return None

    # expression used to sort or group by the field (NULL if the field is missing)
    def value_expr(self, name):
        name, _ = self.split_keyword(name)
        f = self.get(name)
        if f is None or f.nullable is None:
            return None
        return f.nullable


# =================================================
#               Parser
# =================================================
# AST nodes:
#   ('bool'  , [ [occur , node] , ... ])
#   ('term'  , field , text)              text is the unescaped value
#   ('wild'  , field , [ (char , is_wildcard) , ... ])
#   ('regex' , field , pattern)
#   ('range' , field , low , high , include_low , include_high)   low/high None if open
#   ('exists', field)
#   ('all'  ,)
class _Parser(object):

    def __init__(self, text):
        self.s = text
        self.i = 0
        self.n = len(text)

    def error(self, msg):
        raise QueryError("Failed to parse query [" + self.s + "]: " + msg + " (position " + str(self.i) + ")")

    def peek(self):
        return self.s[self.i] if self.i < self.n else u''

    def skip_ws(self):
        while self.i < self.n and self.s[self.i] in _WS:
            self.i += 1

    # check if the keyword (AND, OR, NOT) is on the current position
    def keyword(self, kw):
        if self.s.startswith(kw, self.i):
            j = self.i + len(kw)
            if j >= self.n or self.s[j] in _KEYWORD_STOP:
                self.i = j
                return True
        return False

    def parse(self):
        node = self.parse_query(None)
        self.skip_ws()
        if self.i < self.n:
            self.error("unexpected '" + self.peek() + "'")
        return node

    # Query ::= Modifiers Clause ( Conjunction Modifiers Clause )*
    def parse_query(self, field):
        clauses = []
        while True:
            self.skip_ws()
            if self.i >= self.n or self.peek() == u')':
                break

            # conjunction
            conj = None
            if self.keyword(u'AND') or self.keyword(u'&&'):
                conj = 'AND'
            elif self.keyword(u'OR') or self.keyword(u'||'):
                conj = 'OR'
            if conj is not None and len(clauses) == 0:
                self.error("the query can not start with " + conj)
            self.skip_ws()

            # modifiers
            mod = None
            c = self.peek()
            if self.keyword(u'NOT'):
                mod = 'NOT'
            elif c in u'+-!' and c != u'' and self.i + 1 < self.n and self.s[self.i + 1] not in _WS:
                mod = 'REQ' if c == u'+' else 'NOT'
                self.i += 1
            self.skip_ws()
            if self.i >= self.n or self.peek() == u')':
                self.error("missing term")

            node = self.parse_clause(field)

            # same as the classic lucene query parser (default operator is OR)
            if conj == 'AND' and len(clauses) and clauses[-1][0] != MUST_NOT:
                clauses[-1][0] = MUST
            prohibited  = mod == 'NOT'
            required    = mod == 'REQ' or (conj == 'AND' and not prohibited)
            clauses.append([MUST if required else (MUST_NOT if prohibited else SHOULD), node])

        return ('bool', clauses)

    def parse_group(self, field):
        self.i += 1 # (
        node = self.parse_query(field)
        if self.peek() != u')':
            self.error("missing )")
        self.i += 1
        if len(node[1]) == 0:
            self.error("empty group ()")
        self.no_suffix()
        return node

    # boost and fuzzy/proximity searches are not supported
    def no_suffix(self):
        if self.peek() == u'^':
            self.error("boost (^) is not supported")
        if self.peek() == u'~':
            self.error("fuzzy and proximity (~) searches are not supported")

    # read characters of term, return list of (char , is_escaped)
    def read_term(self, stop_on_colon):
        chars = []
        while self.i < self.n:
            c = self.s[self.i]
            if c == u'\\':
                if self.i + 1 >= self.n:
                    self.error("the query can not end with escape character")
                chars.append((self.s[self.i + 1], True))
                self.i += 2
                continue
            if c in _WS or c in _TERM_STOP:
                break
            if c == u':' and stop_on_colon:
                break
            chars.append((c, False))
            self.i += 1
        return chars

    def read_quoted(self, quote, keep_escape):
        self.i += 1
        out = []
        while True:
            if self.i >= self.n:
                self.error("missing closing " + quote)
            c = self.s[self.i]
            if c == u'\\' and self.i + 1 < self.n:
                nxt = self.s[self.i + 1]
                out.append(c + nxt if keep_escape and nxt != quote else nxt)
                self.i += 2
                continue
            if c == quote:
                self.i += 1
                break
            out.append(c)
            self.i += 1
        return u''.join(out)

    # Clause ::= [ field ':' ] ( Term | '(' Query ')' )
    def parse_clause(self, field):
        if self.peek() == u'(':
            return self.parse_group(field)

        if self.peek() not in u'"/[{':
            start = self.i
            chars = self.read_term(stop_on_colon=True)
            if self.peek() == u':' and len(chars):
                # it is the field name
                field = u''.join([c[0] for c in chars])
                self.i += 1
                self.skip_ws()
                if self.i >= self.n:
                    self.error("missing value of the field " + field)
                if self.peek() == u'(':
                    return self.parse_group(field)
            else:
                self.i = start

        return self.parse_atom(field)

    def parse_atom(self, field):
        c = self.peek()

        # phrase
        if c == u'"':
            text = self.read_quoted(u'"', False)
            self.no_suffix()
            return ('term', field, text)

        # regex
        if c == u'/':
            pattern = self.read_quoted(u'/', True)
            self.no_suffix()
            return ('regex', field, pattern)

        # range
        if c in u'[{':
            return self.parse_range(field)

        chars = self.read_term(stop_on_colon=False)
        if len(chars) == 0:
            self.error("unexpected '" + c + "'")
        self.no_suffix()

        text = u''.join([ch[0] for ch in chars])
        if field == u'_exists_':
            return ('exists', text)

        wild = [(ch[0], (not ch[1]) and ch[0] in u'*?') for ch in chars]
        if not any([w[1] for w in wild]):
            return ('term', field, text)

        # only stars: field has a value
        if all([w[1] and w[0] == u'*' for w in wild]):
            if field is None or field == u'*':
                return ('all',)
            return ('exists', field)

        return ('wild', field, wild)

    def parse_range(self, field):
        include_low = self.peek() == u'['
        self.i += 1
        bounds = []
        for b in range(2):
            self.skip_ws()
            if self.peek() == u'"':
                bounds.append(self.read_quoted(u'"', False))
            else:
                chars = self.read_term(stop_on_colon=False)
                if len(chars) == 0:
                    self.error("invalid range")
                text = u''.join([ch[0] for ch in chars])
                bounds.append(None if (text == u'*' and not chars[0][1]) else text)
            self.skip_ws()
            if b == 0:
                if not self.keyword(u'TO'):
                    self.error("invalid range, missing TO")
        if self.peek() not in u']}' or self.peek() == u'':
            self.error("invalid range, missing ] or }")
        include_high = self.peek() == u']'
        self.i += 1
        self.no_suffix()
        return ('range', field, bounds[0], bounds[1], include_low, include_high)


# =================================================
#               SQL generator
# =================================================
class _Generator(object):

    def __init__(self, schema):
        self.schema = schema

    def gen(self, node):
        return getattr(self, 'gen_' + node[0])(node)

    def gen_all(self, node):
        return u'1'

    def gen_bool(self, node):
        must        = [self.gen(c[1]) for c in node[1] if c[0] == MUST]
        should      = [self.gen(c[1]) for c in node[1] if c[0] == SHOULD]
        must_not    = [self.gen(c[1]) for c in node[1] if c[0] == MUST_NOT]

        if len(must) == 0 and len(should) == 0 and len(must_not) == 0:
            return u'0'

        parts = list(must)
        # if there is required clause, the optional clauses are used only for scoring
        if len(must) == 0 and len(should):
            parts.append(should[0] if len(should) == 1 else u'(' + u' OR '.join(should) + u')')
        for m in must_not:
            parts.append(u'NOT ' + m)
        return u'(' + u' AND '.join(parts) + u')'

    # ---------------- field resolving
    def resolve(self, name):
        if name is None:
            return Field('all'), False
        name, is_keyword = self.schema.split_keyword(name)
        return self.schema.get(name), is_keyword

    # records that has tag matches the condition
    def tagged(self, cond):
        return u"_id IN (SELECT tag_rec FROM " + self.schema.table + u" WHERE dt_l = 'tag' AND tag_rec != '' AND " + cond + u")"

    def wrap(self, f, cond):
        return self.tagged(cond) if f.kind == 'tag' else cond

    # the timestamp stored as ISO string, 2020-01-01T10:00:00
    def ts_value(self, text):
        return text.strip().upper().replace(u' ', u'T')

    # ---------------- leafs
    def gen_exists(self, node):
        f, is_keyword = self.resolve(node[1])
        if f is None:
            return u'0'
        if f.kind == 'all' or f.kind == 'id':
            return u'1'
        if f.kind == 'tag':
            return self.tagged(u'1')
        return u"(" + f.exact + u" != '')"

    def gen_term(self, node):
        if node[1] == u'_exists_':
            return self.gen_exists(('exists', node[2]))
        f, is_keyword = self.resolve(node[1])
        text = node[2]
        if f is None:
            return u'0'
        if f.kind == 'all':
            v = text.lower().replace(u'\n', u' ')
            return u"(position(catch_all, " + sql_str(u'\n' + v + u'\n') + u") > 0)"
        if f.kind == 'id':
            return u"(_id = " + sql_str(text) + u")"
        if f.kind == 'ts':
            return u"startsWith(ts, " + sql_str(self.ts_value(text)) + u")"
        if is_keyword:
            return self.wrap(f, u"(" + f.exact + u" = " + sql_str(text) + u")")
        return self.wrap(f, u"(" + f.lower + u" = " + sql_str(text.lower()) + u")")

    def gen_wild(self, node):
        f, is_keyword = self.resolve(node[1])
        chars = node[2]
        if f is None:
            return u'0'

        if f.kind == 'all':
            chars       = [(c[0].lower().replace(u'\n', u' '), c[1]) for c in chars]
            leading     = chars[0][1]  and chars[0][0]  == u'*'
            trailing    = chars[-1][1] and chars[-1][0] == u'*' and len(chars) > 1
            middle      = chars[(1 if leading else 0):(len(chars) - 1 if trailing else len(chars))]
            if (leading or trailing) and len(middle) and not any([c[1] for c in middle]):
                # *text* , text* , or *text : simple sub-string search
                text = (u'' if leading else u'\n') + u''.join([c[0] for c in middle]) + (u'' if trailing else u'\n')
                return u"(position(catch_all, " + sql_str(text) + u") > 0)"
            pattern = u''
            for c in chars:
                if c[1]:
                    pattern += u'[^\\n]*' if c[0] == u'*' else u'[^\\n]'
                else:
                    pattern += _re_escape(c[0])
            return u"match(catch_all, " + sql_str(u'\\n' + pattern + u'\\n') + u")"

        pattern = u''
        for c in chars:
            if c[1]:
                pattern += u'%' if c[0] == u'*' else u'_'
            else:
                pattern += _like_escape(c[0])

        if f.kind == 'id':
            return u"(_id LIKE " + sql_str(pattern) + u")"
        if f.kind == 'ts':
            return u"(ts LIKE " + sql_str(pattern.upper()) + u")"
        if is_keyword:
            return self.wrap(f, u"(" + f.exact + u" LIKE " + sql_str(pattern) + u")")
        return self.wrap(f, u"(" + f.lower + u" LIKE " + sql_str(pattern.lower()) + u")")

    def gen_regex(self, node):
        f, is_keyword = self.resolve(node[1])
        pattern = node[2]
        if f is None:
            return u'0'
        if f.kind == 'all':
            return u"match(catch_all, " + sql_str(u'(?m)^(?:' + pattern + u')$') + u")"
        pattern = sql_str(u'^(?:' + pattern + u')$')
        if f.kind == 'id' or f.kind == 'ts' or is_keyword:
            return self.wrap(f, u"match(" + f.exact + u", " + pattern + u")")
        return self.wrap(f, u"match(" + f.lower + u", " + pattern + u")")

    def gen_range(self, node):
        f, is_keyword = self.resolve(node[1])
        low, high, include_low, include_high = node[2:]
        if f is None:
            return u'0'
        if f.kind == 'all':
            raise QueryError("Range search needs field name, such as Data.@timestamp:[2020-01-01T00:00:00 TO 2020-01-02T00:00:00]")

        if f.kind == 'ts':
            # "~" is bigger than any character can be found on the timestamp,
            # 2020-01-01T10:00:00~ will include all fractions of the second
            expr = u'ts'
            low  = None if low  is None else self.ts_value(low)  + (u'' if include_low  else u'~')
            high = None if high is None else self.ts_value(high) + (u'~' if include_high else u'')
            include_low = True
        elif f.kind == 'id' or is_keyword:
            expr = f.exact
        else:
            expr = f.lower
            low  = None if low  is None else low.lower()
            high = None if high is None else high.lower()

        parts = [u"(" + f.exact + u" != '')"] if f.kind == 'text' else []
        if low is not None:
            parts.append(expr + (u' >= ' if include_low else u' > ') + sql_str(low))
        if high is not None:
            parts.append(expr + (u' <= ' if include_high else u' < ') + sql_str(high))
        if len(parts) == 0:
            return self.gen_exists(('exists', node[1]))
        return self.wrap(f, u'(' + u' AND '.join(parts) + u')')


# ================================ translate
# translate the lucene query string to ClickHouse condition
# schema: Schema object of the case table
def translate(query, schema):
    if query is None:
        return u'1'
    if not isinstance(query, unicode):
        query = query.decode('utf-8')
    if query.strip() == u'':
        return u'0'
    ast = _Parser(query).parse()
    return _Generator(schema).gen(ast)
