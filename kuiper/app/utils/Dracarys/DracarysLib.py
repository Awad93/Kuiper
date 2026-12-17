import sys
sys.path.append("..")
from Rhaegal.RhaegalLib import Event,Rhaegal
import csv
import argparse
import os
import fnmatch
import json
import logging
import time

__author__ = "AbdulRhman Alfaifi"
__version__ = "1.0"
__maintainer__ = "AbdulRhman Alfaifi"
__license__ = "GPL"
__status__ = "Development"


def InitLogger(logName="Dracarys.log",log_level="INFO"):
    logger = logging.getLogger("Dracarys")

    if log_level == 'INFO':
        handler = logging.StreamHandler()
    else:
        handler = logging.FileHandler(logName,"w+")
    
    formatter = logging.Formatter('%(asctime)s [ %(levelname)-0s ] %(message)s',datefmt="%Y-%m-%dT%H:%M:%SZ")
    handler.setFormatter(formatter)
    handler.formatter.converter = time.gmtime
    logger.addHandler(handler)
    logger.setLevel(log_level)
    return logger

class Dracarys:
    def __init__(self,rhaegal=None,mapper=None):
        self.rhaegal = rhaegal
        self.mapper = mapper
        # rule pre-filter (see BuildIndex), built on first use
        self._index = None
        self._channelCache = {}

        
    def Scan(self, filePath=None , json_records=None):
        if filePath is not None:
            if os.path.isfile(filePath):
                # if provided file is csv
                if filePath.lower().endswith("csv"):
                    for record in self.CSVToJSON(filePath):
                        for rule, event, matchedStr in self.MatchAll(record):
                            yield rule, event, matchedStr

                # if provided file is an iis log file
                elif fnmatch.fnmatch(filePath.lower(),"*u_ex??????.log"):
                    for record in self.IISToJSON(filePath):
                        for rule, event, matchedStr in self.MatchAll(record):
                            
                            yield rule, event, matchedStr
                

                # if provided file is kjson format (kuiper json format)
                elif filePath.endswith("kjson"):
                    with open(filePath) as inFile:
                        for record in inFile:
                            krecord = json.loads(record)
                            record  = krecord['Data']
                            record["Channel"] = krecord['data_type']
                            for rule,event,matchedStr in self.MatchAll(record):
                                del event.EventData['Channel']
                                krecord['Data'] = event.EventData
                                event.EventData = krecord
                                yield rule, event, matchedStr

                # if provided file is a regular json file
                elif filePath.lower().endswith("json"):
                    with open(filePath) as inFile:
                        for record in inFile:
                            record = json.loads(record)
                            record["Channel"] = filePath
                            for rule,event,matchedStr in self.MatchAll(record):
                                yield rule, event, matchedStr

                else:
                    if self.rhaegal.logger:
                        self.rhaegal.logger.warning(f"can not process the file '{filePath}'")
            else:
                raise ValueError(f"The function 'Dracarys.Scan' only acceptes file path")




        elif json_records is not None:
            for record in json_records:
                record["Channel"] = record['data_type'] if 'data_type' in record else None
                for rule,event,matchedStr in self.MatchAll(record):
                    yield rule, event, matchedStr

        else:
            raise ValueError(f"The function 'Dracarys.Scan' should receive either file path or json record")
    
    # ------------------------------------------------------------------
    # Rule pre-filter
    #
    # Testing every record against every rule is what made detection slow.
    # Most rules can only match when some field equals a fixed string
    # (e.g. Event.System.EventID.#text: "4624"), and all of them are bound
    # to a channel. So for each record we only run the rules whose channel
    # and fixed-string field allow a match. The decision itself is still
    # taken by Rhaegal.match(), so the results are the same as testing
    # every rule.
    # ------------------------------------------------------------------

    # a pattern that Rhaegal.StringMatch compares as plain text (no wildcards, no variables)
    @staticmethod
    def IsLiteral(pattern):
        if not isinstance(pattern,str) or pattern == "" or pattern.startswith("$"):
            return False
        return not ("*" in pattern or "?" in pattern or "[" in pattern)

    # returns the list of (field , set of lower-case values): the rule can only
    # match a record if that field holds one of these values
    def RuleConditions(self,rule,seen=()):
        conditions = []
        if not isinstance(rule.include,dict):
            return conditions
        for key,value in rule.include.items():
            if key == "rule":
                # private rules wrapper: it needs every listed private rule to match
                if isinstance(value,list):
                    for privateRuleName in value:
                        found = [r for r in self.rhaegal.ruleSet if r.name == privateRuleName]
                        if found:
                            if found[0].name not in seen and found[0] is not rule:
                                conditions += self.RuleConditions(found[0],seen + (rule.name,))
                            break
                break
            if not isinstance(key,str) or key.split(".")[0] == "rhaegal":
                continue
            if isinstance(value,list):
                if len(value) and all(self.IsLiteral(v) for v in value):
                    conditions.append((key,frozenset(v.lower() for v in value)))
            elif self.IsLiteral(value):
                conditions.append((key,frozenset([value.lower()])))
        return conditions

    def BuildIndex(self):
        ruleSet = self.rhaegal.ruleSet
        conditions = [self.RuleConditions(rule) for rule in ruleSet]
        # the more distinct values a field has over the rules, the fewer rules are left per record
        distinct = {}
        for ruleConditions in conditions:
            for key,values in ruleConditions:
                distinct.setdefault(key,set()).update(values)
        always = []
        keyed  = {}
        for i,ruleConditions in enumerate(conditions):
            if not ruleConditions:
                always.append(i)
                continue
            key,values = max(ruleConditions,key=lambda c: (len(distinct[c[0]]),-len(c[1])))
            keyed.setdefault(key,[]).append((i,values))
        self._index = (ruleSet,len(ruleSet),always,keyed)
        self._channelCache = {}

    # the part of the index that applies to the records of one channel
    def ChannelIndex(self,channel):
        ruleSet,_,always,keyed = self._index
        def applies(i):
            ruleChannel = ruleSet[i].channel
            if not ruleChannel:
                return True
            if not isinstance(ruleChannel,str) or ruleChannel.startswith("$"):
                return True
            return bool(self.rhaegal.StringMatch(channel.lower(),ruleChannel.lower()))
        chAlways = [i for i in always if applies(i)]
        chKeyed  = []
        for key,rules in keyed.items():
            byValue  = {}
            allRules = []
            for i,values in rules:
                if applies(i):
                    allRules.append(i)
                    for v in values:
                        byValue.setdefault(v,[]).append(i)
            if allRules:
                chKeyed.append((key,byValue,allRules))
        if len(self._channelCache) > 10000:
            self._channelCache = {}
        self._channelCache[channel] = (chAlways,chKeyed)
        return chAlways,chKeyed

    # the rules (positions in ruleSet, in order) that could match the event, None if all of them have to be tested
    def Candidates(self,eventObj):
        # with a logger every rule is tested, so the log has the same warnings as before
        if self.rhaegal.logger:
            return None
        channel = getattr(eventObj,"Channel",None)
        if not isinstance(channel,str):
            return None
        index = self._index
        if index is None or index[0] is not self.rhaegal.ruleSet or index[1] != len(self.rhaegal.ruleSet):
            self.BuildIndex()
        channelIndex = self._channelCache.get(channel)
        if channelIndex is None:
            channelIndex = self.ChannelIndex(channel)
        chAlways,chKeyed = channelIndex
        candidates = list(chAlways)
        for key,byValue,allRules in chKeyed:
            value = eventObj.getDataJsonPath(key)
            if value is None:
                continue
            if isinstance(value,str):
                rules = byValue.get(value.lower())
                if rules:
                    candidates += rules
            else:
                candidates += allRules
        if len(candidates) > 1:
            candidates.sort()
        return candidates

    # this function will try to find if the record match any of the rules
    def MatchAll(self,record):
        eventObj = Event(raw=record)
        ruleSet = self.rhaegal.ruleSet
        candidates = self.Candidates(eventObj)
        if candidates is None:
            for rule in ruleSet:
                matchedStr = self.rhaegal.match(rule,eventObj)
                if matchedStr:
                    eventObj.EventData['rhaegal'] = rule.getRuleDetails()
        else:
            match = self.rhaegal.match
            matchedStr = False
            last = len(ruleSet) - 1
            for i in candidates:
                rule = ruleSet[i]
                result = match(rule,eventObj)
                if result:
                    eventObj.EventData['rhaegal'] = rule.getRuleDetails()
                if i == last:
                    matchedStr = result
            rule = ruleSet[last]

        yield rule,eventObj,matchedStr

    # this function convert csv to json,
    def CSVToJSON(self,filePath):
        with open(filePath) as csv_file:
            csv_reader = csv.reader(csv_file, delimiter=',')
            headers = next(csv_reader,None)
            for row in csv_reader:
                res = {"Channel":filePath}
                for i,col in enumerate(headers):
                    try:
                        res[col]=row[i]
                    except IndexError:
                        res[col]=''
                    except Exception as e:
                        if self.rhaegal.logger:
                            self.rhaegal.logger.error(e)
                yield res

    # this function will convert the IIS logs to json format
    def IISToJSON(self,filePath):
        with open(filePath) as log:
            for record in log:
                if record.startswith("#"):
                    if record.startswith("#Fields: "):
                        fields = record.replace("#Fields: ","").split()
                    else:
                        continue
                else:
                    recordParts = record.split()
                    res = {"Channel":filePath}
                    for i,field in enumerate(fields):
                        try:
                            res[field]=recordParts[i]
                        except Exception as e:
                            if self.rhaegal.logger:
                                self.rhaegal.logger.error(e)
                    yield res
                
