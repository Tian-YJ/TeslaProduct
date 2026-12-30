#!/usr/bin/env python3
"""Lossless MLE validation, profiling, and separately extractable business rules.

This module never rewrites source facts or writes business tables. BusinessRules
depends only on its supplied context and standard-library helpers. Generic
profiling, envelopes, and gate evaluation remain reusable without BusinessRules.
"""
from __future__ import annotations
import argparse
import base64
import collections
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import re
import struct
import zlib

RULE_VERSION = '20261119.boardSku.2'
KINDS = {'null':0, 'bool':1, 'int':2, 'float':3, 'text':4}
REVERSE_KINDS = {v:k for k,v in KINDS.items()}

def jsonText(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)

def canonicalHash(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
        separators=(',', ':'), allow_nan=False).encode()).hexdigest()

def noDuplicateKeys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON key: ' + key)
        result[key] = value
    return result

def strictLoad(path):
    with Path(path).open() as handle:
        return json.load(handle, object_pairs_hook=noDuplicateKeys,
            parse_constant=lambda value: (_ for _ in ()).throw(ValueError('Nonfinite number: '+value)))

def kindOf(value):
    if value is None: return 'null'
    if isinstance(value, bool): return 'bool'
    if isinstance(value, int): return 'int'
    if isinstance(value, float):
        if not math.isfinite(value): raise ValueError('Nonfinite JSON number')
        return 'float'
    if isinstance(value, str): return 'text'
    if isinstance(value, dict): return 'object'
    if isinstance(value, list): return 'array'
    raise TypeError(type(value).__name__)

def encodeKey(key):
    return '__mleKey_'+key.encode('utf-8').hex() if '.' in key or key.startswith('__mleKey_') or any(ord(c)<32 for c in key) else key

def structuralOnly(spec):
    return spec=='n' or (isinstance(spec,list) and ((spec[0]=='o' and all(structuralOnly(v) for _,v in spec[1])) or (spec[0]=='a' and all(structuralOnly(v) for v in spec[1]))))

def packEnvelope(value):
    """Queryable JSON plus compact structural metadata; never an opaque source blob."""
    def visit(item):
        kind = kindOf(item)
        if kind == 'object':
            payload, children = {}, []
            for key, child in item.items():
                encoded, shape = visit(child)
                # Encode keys, not business values: avoids dot/escape collisions in JSON paths.
                safeKey = encodeKey(key)
                payload[safeKey] = encoded
                children.append([key, shape])
            return payload, ['o', children]
        if kind == 'array':
            if all(not isinstance(v, (dict, list)) for v in item):
                codes = bytes(KINDS[kindOf(v)] for v in item)
                values = [str(v) if isinstance(v,int) and not isinstance(v,bool) and abs(v)>2**53 else v for v in item]
                # Tagged scalar values prevent array inference from changing numeric types.
                # Each homogeneous source type remains a separate queryable typed array.
                groups = {}
                for index, child in enumerate(item):
                    childKind = kindOf(child)
                    if childKind == 'null': continue
                    indices, vals = groups.setdefault(childKind, [[], []])
                    indices.append(index)
                    vals.append(str(child) if childKind == 'int' and abs(child)>2**53 else child)
                payload = {'length':len(item)}
                for childKind,(indices,vals) in groups.items():
                    # Int values use signed decimal strings only when the group exceeds safe numeric coercion.
                    asText = childKind == 'int' and any(isinstance(v,str) for v in vals)
                    if asText: vals = [str(item[i]) for i in indices]
                    payload[childKind] = {'indices':indices, 'values':vals, 'integerText':asText}
                return payload, ['s', len(item), base64.b64encode(zlib.compress(codes)).decode(), [i for i,v in enumerate(item) if isinstance(v,float) and v==0 and math.copysign(1,v)<0]]
            pairs = [visit(v) for v in item]
            # Index keys retain ragged/object arrays without database array type coercion.
            return {'i'+str(i):p[0] for i,p in enumerate(pairs)}, ['a',[p[1] for p in pairs]]
        if kind == 'int' and abs(item)>2**53:
            return str(item), 'I'
        if kind == 'float':
            # Exact original IEEE representation also preserves signed zero across drivers.
            return item, ['f', struct.pack('>d',item).hex()]
        return item, {'null':'n','bool':'b','int':'i','text':'t'}[kind]
    payload, tree = visit(value)
    shape = base64.b64encode(zlib.compress(jsonText(tree).encode(),6)).decode()
    return {'value':payload}, shape

def restoreEnvelope(payload, shape):
    tree = json.loads(zlib.decompress(base64.b64decode(shape)))
    def recover(data, spec):
        if isinstance(spec,str):
            if spec == 'n': return None
            if spec in ('i','I'): return int(data)
            if spec == 'b':
                if data not in (True,False,0,1): raise ValueError('Boolean value changed')
                return bool(data)
            if spec == 't':
                if not isinstance(data,str): raise ValueError('Text type changed')
                return data
            raise ValueError('Unknown scalar encoding')
        if spec[0] == 'f':
            original = struct.unpack('>d', bytes.fromhex(spec[1]))[0]
            if float(data) != original: raise ValueError('Float value changed')
            return original
        if spec[0] == 'o':
            data=data if isinstance(data,dict) else {}
            result = {}
            for key, child in spec[1]:
                safeKey = encodeKey(key)
                if safeKey not in data and not structuralOnly(child): raise ValueError('Missing stored field: '+key)
                result[key] = recover(data.get(safeKey),child)
            if set(data)-{encodeKey(k) for k,_ in spec[1]}:
                raise ValueError('Unexpected stored object member')
            return result
        if spec[0] == 'a':
            data=data if isinstance(data,dict) else {}
            expected = {'i'+str(i) for i in range(len(spec[1]))}
            required = {'i'+str(i) for i,child in enumerate(spec[1]) if not structuralOnly(child)}
            if set(data)-expected or required-set(data): raise ValueError('Object array positions changed')
            return [recover(data.get('i'+str(i)),child) for i,child in enumerate(spec[1])]
        if spec[0] == 's':
            length = spec[1]
            if data.get('length') != length: raise ValueError('Array length changed')
            codes = zlib.decompress(base64.b64decode(spec[2]))
            if len(codes) != length: raise ValueError('Invalid type mask')
            result, seen = [None]*length, set()
            for childKind in ['bool','int','float','text']:
                group = data.get(childKind)
                if not group: continue
                indices, vals = group['indices'],group['values']
                if len(indices)!=len(vals): raise ValueError('Sparse values/positions differ')
                for index, val in zip(indices,vals):
                    index=int(index)
                    if index in seen or not 0<=index<length: raise ValueError('Invalid/duplicate array position')
                    if REVERSE_KINDS[codes[index]] != childKind: raise ValueError('Array source type changed')
                    seen.add(index)
                    if childKind=='int': val=int(val)
                    elif childKind=='float': val=float(val)
                    elif childKind=='bool': val=bool(val)
                    elif not isinstance(val,str): raise ValueError('Array text changed')
                    result[index]=val
            if seen != {i for i,c in enumerate(codes) if c!=0}: raise ValueError('Missing array values')
            for index in spec[3] if len(spec)>3 else []:
                if result[index] != 0: raise ValueError('Signed-zero value changed')
                result[index]=-0.0
            return result
        raise ValueError('Unknown container encoding')
    return recover(payload.get('value'),tree)

def profileDocument(value, scopeResolver=None):
    fields, counts = {}, collections.Counter()
    def walk(item,path,scope=None):
        scope=scopeResolver(item,path,scope) if scopeResolver else scope
        identity=(scope or {}).get('identity',{})
        kind=kindOf(item); key=jsonText([identity,path])
        row=fields.setdefault(key,{'pathTokens':list(path),'scope':identity,'kinds':{},'occurrences':0,'arraySlots':0,'nullSlots':0})
        row['kinds'][kind]=row['kinds'].get(kind,0)+1;row['occurrences']+=1
        counts[kind]+=1
        if kind=='text' and len(item)<=1024:
            examples=row.setdefault('valueExamples',[])
            if item not in examples and len(examples)<8:examples.append(item)
        if isinstance(item,dict):
            for k,v in item.items():walk(v,(*path,k),scope)
        elif isinstance(item,list):
            row['arraySlots']+=len(item);counts['arraySlots']+=len(item)
            if all(not isinstance(v,(dict,list)) for v in item):
                types=collections.Counter();zeros=0
                for child in item:
                    childKind=kindOf(child);types[childKind]+=1
                    if childKind in ('int','float') and child==0:zeros+=1
                counts['primitiveArraySlots']+=len(item);counts['zeroValues']+=zeros
                accumulated=collections.Counter(row.get('elementKinds',{}));accumulated.update(types)
                row['elementKinds']=dict(accumulated);row['nullSlots']+=types.get('null',0)
                row['minArrayLength']=min(row.get('minArrayLength',len(item)),len(item))
                counts['nullSlots']+=types.get('null',0);counts['nonNullValues']+=len(item)-types.get('null',0)
                row['maxArrayLength']=max(row.get('maxArrayLength',0),len(item))
            else:
                for child in item:walk(child,(*path,None),scope)
    walk(value,())
    return {'counts':dict(counts),'fields':list(fields.values()),
        'structureFingerprint':canonicalHash(sorted((k,sorted(v['kinds']),sorted(v.get('elementKinds',{}))) for k,v in fields.items()))}

# -------------------- Extractable business-rules module --------------------
class BusinessRules:
    """No database/parser dependencies; replaceable via the analyzeDocument hook."""
    def __init__(self, context):
        self.context=context;self.issues=context['issues'];self.routes=[]
        self.sourcePathInfo = self.parseSourcePath(context.get('sourceContext', {}))
        context['sourcePathInfo'] = self.sourcePathInfo
        self.pathProducts = [
            {'productCode': run['productCode'], 'BoardSku': run['BoardSku'],
             'PartNumber': run['PartNumber'], 'memberDirectory': run['PathComponent']}
            for run in self.sourcePathInfo.get('Runs', []) if run.get('productCode')
        ]

    @staticmethod
    def boardFamily(value):
        if not isinstance(value,str):return None
        match=re.fullmatch(r'(G[0-9]{3,})(?:-[A-Za-z0-9]+)*',value.strip(),re.I)
        return match.group(1).upper() if match else None

    @staticmethod
    def parseSourcePath(source):
        """Archive-name facts only. No inferred timezone, yield or test outcome."""
        chain=source.get('memberChain',[])
        if isinstance(chain,str):
            try:chain=json.loads(chain)
            except ValueError:chain=[]
        chain=chain if isinstance(chain,list) else []
        names=[m['name'] for m in chain if isinstance(m,dict) and isinstance(m.get('name'),str)]
        if isinstance(source.get('mleName'),str):names.append(source['mleName'])
        facts={}
        if source.get('sourcePath'):facts['SourceZIP']=source['sourcePath']
        if chain:facts['MemberChain']=chain
        if names:facts['MleName']=names[-1].replace(chr(92),'/').rsplit('/',1)[-1]
        runs=[];seen=set()
        pattern=re.compile(r'^(?P<Facility>[A-Za-z0-9]+)_[^_]+_(?P<PartNumber>[^_]+)_(?P<ProdSN>[^_]+)_(?P<StationResult>[PF])_(?P<Station>[^_]+)_(?P<TimestampRaw>[0-9]{8}T[0-9]{6}Z)$')
        for name in names:
            for component in name.replace(chr(92),'/').split('/'):
                normalized=component[:-4] if component.lower().endswith('.zip') else component
                if normalized in seen:continue
                match=pattern.fullmatch(normalized)
                if not match:continue
                seen.add(normalized);record={'PathComponent':normalized,**match.groupdict()}
                part=re.fullmatch(r'[0-9]{3}-2(?P<BoardSku>G[0-9]{3,}-[A-Za-z0-9]+)-[A-Za-z0-9]+',record['PartNumber'],re.I)
                if part:
                    record.update(part.groupdict());record['productCode']=BusinessRules.boardFamily(record['BoardSku'])
                # TimestampRaw deliberately remains String, including its literal Z.
                runs.append(record)
        if runs:facts['Runs']=runs
        return facts

    def productBinding(self,document,info=None):
        boards=document.get('BoardInfo',[])
        boards=[(i,b) for i,b in enumerate(boards) if isinstance(b,dict)] if isinstance(boards,list) else []
        matches=[]
        if isinstance(info,dict):
            for index,board in boards:
                chips=board.get('ChipInfo',[])
                if isinstance(chips,list) and any(isinstance(chip,dict) and self.sameDevice(info,chip) for chip in chips):matches.append((index,board))
        selected=matches or boards
        skus=[b.get('BoardSku') for i,b in selected if b.get('BoardSku') not in (None,'')]
        codes={self.boardFamily(value) for value in skus}-{None}
        pathCodes={item['productCode'] for item in self.pathProducts}
        pathSkus = {item['BoardSku'].upper() for item in self.pathProducts}
        resolvedSkus = {
            value.strip().upper() for value in skus
            if self.boardFamily(value) and '-' in value
        }
        problems=[]
        if info is not None and len(selected) > 1 and (len(resolvedSkus) > 1 or len(skus) < len(selected)):
            problems.append(('BOARD_SKU_BINDING_AMBIGUOUS','Actual test could refer to boards with different or missing SKUs'))
        if any(self.boardFamily(value) is None for value in skus):
            problems.append(('BOARD_SKU_FORMAT_REVIEW','Nonempty BoardSku does not match an approved board-family format'))
        if len(pathCodes)>1:
            problems.append(('SOURCE_PRODUCT_AMBIGUOUS','Original archive member chain contains different product families'))
        code=next(iter(codes)) if len(codes)==1 else None
        basis='BoardSku' if code else None
        if len(codes)>1:
            problems.append(('PRODUCT_BINDING_AMBIGUOUS','Multiple board families remain after actual device matching'))
        elif code:
            if pathCodes and code not in pathCodes:
                problems.append(('BOARD_SKU_PATH_CONFLICT','BoardSku and original archive member product differ'))
        elif not skus and len(pathCodes)==1:
            code=next(iter(pathCodes));basis='sourceMemberPath'
            if len(pathSkus) == 1:
                resolvedSkus = pathSkus
            else:
                problems.append(('SOURCE_BOARD_SKU_AMBIGUOUS','Multiple full SKUs in the original member directories'))
        if code is None and not problems:
            problems.append(('PRODUCT_BINDING_UNRESOLVED','Neither BoardSku nor original member path resolves a product family'))
        # A path part number and an installed board can use different SKUs
        # within the same family. Keep both, with the installed board preferred.
        return {'productCode':code,'BoardSku':skus,'basis':basis,
            'resolvedBoardSkus':sorted(resolvedSkus),'pathBoardSkus':sorted(pathSkus),
            'matchedBoardIndices':[i for i,b in matches],
            'candidateBoardIndices':[i for i,b in selected],
            'pathProducts':self.pathProducts,'problems':problems}

    def profileScope(self,value,path,scope):
        scope=dict(scope or {'identity':{}})
        if not isinstance(value,dict):return scope
        identity=dict(scope.get('identity',{}))
        if 'ModsRuns' in value:
            identity={'ReportVersion':value.get('ReportVersion'),
                'MleVersion':value.get('SystemInfo',{}).get('MleVersion') if isinstance(value.get('SystemInfo'),dict) else None,
                'ModsVersion':value.get('SystemInfo',{}).get('ModsVersion') if isinstance(value.get('SystemInfo'),dict) else None}
            scope['document']=value
        if len(path)>=2 and path[-2]=='ModsRuns' and path[-1] is None:
            command=value.get('CommandLine',{})
            identity={**identity,'Script':command.get('Script') if isinstance(command,dict) else None}
        if len(path)>=2 and path[-2]=='Tests' and path[-1] is None:
            info=value.get('Info',{})
            if isinstance(info,dict):
                binding=self.productBinding(scope.get('document',{}),info)
                identity={**identity,'Name':info.get('Name'),'Num':info.get('Num'),
                    'productCode':binding['productCode']}
        scope['identity']=identity
        return scope

    def issue(self, code, path, message, status='unknown', blocking=True, evidence=None):
        self.issues.append({'ruleUid':code,'sourcePathTokens':list(path),'status':status,
            'blocking':blocking,'message':message,'evidence':evidence})

    def sameDevice(self, left, right):
        comparisons=[left[k]==right[k] for k in ('Device_Key','Gpu') if k in left and k in right]
        return bool(comparisons) and all(comparisons)

    def parseTime(self,value):
        if not isinstance(value,str):return None
        try:
            stamp=dt.datetime.fromisoformat(value.replace('Z','+00:00'))
            return stamp.astimezone(dt.timezone.utc) if stamp.tzinfo else None
        except ValueError:return None

    def inspect(self, document):
        docs=document if isinstance(document,list) else [document]
        self.context['testElementCount']=0
        self.context['productBindings']=[]
        if not docs:self.issue('EMPTY_DECODED_DOCUMENTS',[],'Decoder returned no documents; producer evidence required')
        for di,doc in enumerate(docs):
            if not isinstance(doc,dict):
                self.issue('DOCUMENT_NOT_OBJECT',[di],'Top-level document is not an object','fail');continue
            if 'ReportVersion' not in doc:self.issue('UNKNOWN_REPORT_SHAPE',[di],'Source report identity is absent; preserve and review before loading')
            documentBinding=self.productBinding(doc)
            self.context['productBindings'].append({'documentIndex':di,**documentBinding})
            # Even a run without Tests retains product/source conflict evidence.
            for code,message in documentBinding['problems']:
                if code not in ['PRODUCT_BINDING_AMBIGUOUS','PRODUCT_BINDING_UNRESOLVED']:
                    self.issue(code,[di,'BoardInfo'],message,evidence=documentBinding)
            runs=doc.get('ModsRuns',[])
            if runs is None:continue
            if not isinstance(runs,list):
                self.issue('RUNS_NOT_ARRAY',[di,'ModsRuns'],'ModsRuns is not an array','fail');continue
            for ri,run in enumerate(runs):
                if not isinstance(run,dict):
                    self.issue('RUN_NOT_OBJECT',[di,'ModsRuns',ri],'Actual run is not an object','fail');continue
                headers=run.get('ModsHeader',[])
                if not isinstance(headers,list):headers=[]
                headers=[h for h in headers if isinstance(h,dict)]
                tests=run.get('Tests',[])
                if tests is None:continue
                if not isinstance(tests,list):
                    self.issue('TESTS_NOT_ARRAY',[di,'ModsRuns',ri,'Tests'],'Tests is not an array','fail');continue
                self.context['testElementCount']+=len(tests)
                for ti,test in enumerate(tests):
                    path=[di,'ModsRuns',ri,'Tests',ti]
                    if not isinstance(test,dict):
                        self.issue('TEST_NOT_OBJECT',path,'Actual test is not an object','fail');continue
                    info=test.get('Info',{})
                    if not isinstance(info,dict):
                        self.issue('TEST_INFO_SHAPE',path+['Info'],'Test Info is not an object');continue
                    matches=[h for h in headers if self.sameDevice(info,h)]
                    if len({canonicalHash(h) for h in matches})>1:
                        self.issue('DEVICE_BINDING_AMBIGUOUS',path+['Info'],'Multiple differing source device headers match this test; product equality alone cannot resolve device identity',evidence={'matchingHeaders':len(matches)})
                    binding=self.productBinding(doc,info)
                    for code,message in binding['problems']:
                        self.issue(code,path+['Info'],message,evidence=binding)
                    # ModsHeader.Product stays an original fact, not the routing key.
                    productValues={h['Product'] for h in matches if isinstance(h.get('Product'),str) and h['Product']}
                    product=next(iter(productValues)) if len(productValues)==1 else None
                    name=info.get('Name')
                    if not isinstance(name,str) or not name:
                        self.issue('TEST_IDENTITY_UNRESOLVED',path+['Info'],'Actual test Name is missing');continue
                    script=run.get('CommandLine',{}).get('Script') if isinstance(run.get('CommandLine'),dict) else None
                    if script is None:self.issue('SCRIPT_IDENTITY_UNRESOLVED',path,'No source Script for test identity')
                    summaries=[]
                    for key in ('GpuSummary','DeviceSummary'):
                        if isinstance(run.get(key),list):
                            summaries += [s for s in run[key] if isinstance(s,dict) and self.sameDevice(info,s)]
                    intervals=[]
                    for summary in summaries:
                        start=self.parseTime(summary.get('StartTime'));end=self.parseTime(summary.get('EndTime'))
                        if start and end and end>=start:intervals.append((start,end))
                    months={int(s.strftime('%Y%m')) for s,e in intervals}
                    month=next(iter(months)) if len(months)==1 else None
                    if month is None:self.issue('PARTITION_TIME_UNRESOLVED',path,
                        'No unambiguous timezone-aware source run start month; preserve source timestamps without inventing a date',
                        blocking=self.context.get('requirePartitionMonth',True))
                    elif self.context.get('enforceActiveMonths',True) and month not in self.context['allowedMonths']:
                        self.issue('OUTSIDE_ACTIVE_MONTH',path,'Source actual run month is outside active partitions',evidence={'month':month})
                    self.routes.append({'documentIndex':di,'runIndex':ri,'testIndex':ti,
                        'Product':product,'productCode':binding['productCode'],'productEvidence':binding,
                        'Script':script,'Name':name,'Num':info.get('Num'),
                        'partitionMonth':month,'partitionBasis':'sourceRunInterval',
                        'StartTime':intervals[0][0].isoformat() if intervals else None})
                    self.inspectTest(test,path)
                # State evidence is kept at its original scope; never rewrite Rc.
                def inspectState(item,path):
                    if isinstance(item,dict):
                        for k,v in item.items():
                            if k=='Tests':continue
                            if k=='CableController' and v=='INIT FAILED':
                                self.issue('SUBSYSTEM_STATUS_SCOPE_REVIEW',path+[k],
                                    'CableController state does not establish the outcome of the entire run',evidence=v)
                            elif isinstance(v,(dict,list)):inspectState(v,path+[k])
                    elif isinstance(item,list):
                        for i,v in enumerate(item):inspectState(v,path+[i])
                inspectState(run,[di,'ModsRuns',ri])
        return self.routes

    def inspectTest(self,test,path):
        data=test.get('Data',{});results=test.get('Results',{})
        if not isinstance(data,dict):return
        sensor=data.get('SensorData')
        if isinstance(sensor,dict):
            axes={k:v for k,v in sensor.items() if isinstance(v,list) and k in ('TestTimestampsUs','TimestampUs','TimestampsUs')}
            if len(axes)==1:
                axis=next(iter(axes.values()))
                for key,values in sensor.items():
                    if isinstance(values,list) and all(not isinstance(v,(dict,list)) for v in values) and len(values)!=len(axis):
                        self.issue('SAMPLING_AXIS_LENGTH_REVIEW',path+['Data','SensorData',key],
                            'Array length differs from candidate time axis; do not trim or fill',evidence={'length':len(values),'axisLength':len(axis)})
            summaries=results.get('SensorSummary',{}) if isinstance(results,dict) else {}
            for key,values in sensor.items():
                if key.startswith('SocketID') and isinstance(values,list):
                    valid=[v for v in values if isinstance(v,(int,float)) and not isinstance(v,bool)]
                    summary=summaries.get(key,{}) if isinstance(summaries,dict) else {}
                    if valid and max(valid)==0 and isinstance(summary,dict) and summary.get('Max') not in (None,0):
                        self.issue('SOCKET_ID_SUMMARY_REVIEW',path+['Results','SensorSummary',key],
                            'Source maximum differs from full observed zero samples; preserve both',evidence={'sourceMax':summary.get('Max'),'observedMax':0})
        # ParentTestSeq self-reference, nonzero Rc, and absent metrics are never generic failures.
# -------------------- End of extractable business-rules module --------------------

def analyzeDocument(document, sourceContentUid, allowedMonths=(202611,), businessFactory=BusinessRules, policy=None, sourceContext=None):
    issues=[]
    enforceActiveMonths=(policy or {}).get('enforceActiveMonths',True)
    if type(enforceActiveMonths) is not bool:
        raise ValueError('enforceActiveMonths must be a boolean')
    requirePartitionMonth=(policy or {}).get('requirePartitionMonth',True)
    if type(requirePartitionMonth) is not bool:
        raise ValueError('requirePartitionMonth must be a boolean')
    context={'sourceContentUid':sourceContentUid,'allowedMonths':list(allowedMonths),
        'enforceActiveMonths':enforceActiveMonths,'requirePartitionMonth':requirePartitionMonth,
        'issues':issues,'sourceContext':sourceContext or {}}
    business=businessFactory(context) if businessFactory else None
    if 'sourcePathInfo' not in context:
        context['sourcePathInfo']=BusinessRules.parseSourcePath(context['sourceContext'])
    profile=profileDocument(document,getattr(business,'profileScope',None))
    routes=business.inspect(document) if business else []
    if profile['counts'].get('primitiveArraySlots',0)!=profile['counts'].get('nullSlots',0)+profile['counts'].get('nonNullValues',0):
        raise ValueError('Array profiling conservation failed')
    for issue in issues:
        issue['evidenceSha256']=canonicalHash([sourceContentUid,issue['ruleUid'],issue['sourcePathTokens'],issue.get('evidence')])
        for review in (policy or {}).get('approvedReviews',[]):
            if issue['status']=='fail' or issue['ruleUid'] not in ['SUBSYSTEM_STATUS_SCOPE_REVIEW','SOCKET_ID_SUMMARY_REVIEW','SAMPLING_AXIS_LENGTH_REVIEW']:continue
            if review.get('approved') is True and review.get('sourceContentUid')==sourceContentUid and review.get('ruleUid')==issue['ruleUid'] and review.get('evidenceSha256')==issue['evidenceSha256'] and review.get('reviewer') and review.get('reason') and review.get('reviewUid'):
                issue.update(blocking=False,reviewUid=review['reviewUid'],restriction=review.get('restriction','Raw facts only; no inferred pass/fail or unverified numeric interpretation'))
    decision='reject' if any(i['status']=='fail' and i['blocking'] for i in issues) else (
        'hold' if any(i['blocking'] for i in issues) else 'allow')
    return {'sourceContentUid':sourceContentUid,'ruleVersion':RULE_VERSION,
        'canonicalJsonSha256':canonicalHash(document),'profile':profile,'routes':routes,
        'issues':issues,'gateDecision':decision,'testElementCount':context.get('testElementCount',0),
        'sourceContext':context['sourceContext'],'productBindings':context.get('productBindings',[]),
        'partitionPolicy':{'enforceActiveMonths':enforceActiveMonths,
            'requirePartitionMonth':requirePartitionMonth,'basis':'sourceRunStartTime'},
        'sourcePathInfo':context['sourcePathInfo'],
        'analysisRestrictions':['No inferred absolute test/sample timestamps; source run times remain distinct from archive dates','Source archive TimestampRaw is not asserted to be UTC; source StationResult is separate from test Results']}

def selfTest():
    fixtures=[{'null':None,'empty':{},'arr':[],'allNull':[None,None],
        'mixed':[None,0,1.0,False,'',2**90,-0.0],'a.b':{'%2E':[1,None,2]},
        'ragged':[[1],[],[None,{'x':2}]],'Progress%':0},
        [{'ModsRuns':[]},{}]]
    for x in fixtures:
        p,s=packEnvelope(x)
        y=restoreEnvelope(p,s)
        assert canonicalHash(x)==canonicalHash(y)
        # Simulate ClickHouse removing object-null keys.
        def removeNulls(v):
            if isinstance(v,dict):return {k:removeNulls(x) for k,x in v.items() if x is not None}
            if isinstance(v,list):return [removeNulls(x) for x in v]
            return v
        assert canonicalHash(x)==canonicalHash(restoreEnvelope(removeNulls(p),s))
    p,s=packEnvelope({'value':[1,None,0]})
    p['value']['value']['int']['indices']=[0,0]
    try:restoreEnvelope(p,s)
    except ValueError:pass
    else:raise AssertionError('Duplicate array position accepted')
    print('Validation selfTest passed: types, null/absence, empty/ragged arrays, sparse indices, big integers, signed zero, dotted keys')

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=['selfTest','analyze'])
    parser.add_argument('--input',type=Path)
    args=parser.parse_args()
    if args.mode=='selfTest':selfTest();return
    value=strictLoad(args.input);report=analyzeDocument(value,canonicalHash(value))
    report['profile'].pop('fields',None)
    print(json.dumps(report,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
