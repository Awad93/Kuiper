from Rhaegal.RhaegalLib import Event,Rhaegal
import Rhaegal.RhaegalLib as RhaegalLib
import argparse
import logging
import time
import glob
import sys
import os
from DracarysLib import Dracarys,InitLogger
import json
import traceback

__author__ = "AbdulRhman Alfaifi"
__version__ = "1.1"
__maintainer__ = "AbdulRhman Alfaifi"
__license__ = "GPL"
__status__ = "Development"                


# scan the files and write the records to the output file (or stdout)
def ScanFiles(rd, files, output_path=None):
    output_file = open(output_path , 'w') if output_path else None
    try:
        for path in files:
            path = os.path.abspath(path)
            for rule, record, matchedStr in rd.Scan(filePath=path):
                if output_file is None:
                    print(json.dumps(record.EventData))
                else:
                    output_file.write(json.dumps(record.EventData) + "\n")
    finally:
        if output_file is not None:
            output_file.close()


# keep the process (and the loaded rules) alive and scan files on request:
# each line on stdin is a json request {"input": <path or glob>, "output": <path>},
# answered with one json line on stdout {"ok": true} or {"ok": false, "error": <reason>}.
# it stops when stdin is closed.
def Serve(rd):
    replies = sys.stdout
    # anything printed while scanning should not be mixed with the replies
    sys.stdout = sys.stderr
    while True:
        line = sys.stdin.readline()
        if not line:
            break
        if not line.strip():
            continue
        try:
            request = json.loads(line)
            ScanFiles(rd, glob.glob(request["input"], recursive=True), request["output"])
            reply = {"ok": True}
        except Exception:
            reply = {"ok": False, "error": traceback.format_exc()}
        replies.write(json.dumps(reply) + "\n")
        replies.flush()


if "__main__" == __name__:
    parser = argparse.ArgumentParser(description='Dracarys, Detect malicious activities using Rhaegal rules')

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("-if", "--input_file", help="Path that contains CSV,IIS logs or JSONL files to be parsed (Accept glob)")
    group.add_argument("-ir", "--input_record", help="List of json records to match the rules with, (example: [{...},{...}]")
    group.add_argument("--serve", help="Keep running and scan the files requested on stdin (one json per line: {\"input\": path, \"output\": path})",action="store_true",default=False)

    parser.add_argument("-of", "--output_file", help="write output records to the file, if not specified it will print it in stdout")
    parser.add_argument("-rp","--rulesPath", help='Path that contains Rhaegal rules',required=True)
    parser.add_argument("--no-log", help='Do not create log file',action="store_true",default=False)
    parser.add_argument("--log-file", help='Log file path',default="Dracarys.log")
    parser.add_argument("--log-level",choices=['CRITICAL','ERROR','WARNING','INFO','DEBUG'], help='Logging level (Defaults to INFO)',default="INFO")
    parser.add_argument("-v","--version", help='Print version number',action="store_true",default=False)
    args = parser.parse_args()
    if args.version:
        print(f"Dracarys v{__version__}")
        print(f"RhaegalLib v{RhaegalLib.__version__}")
        sys.exit()

    if args.input_file:
        files = glob.glob(args.input_file, recursive=True)
    if args.input_record:
        records = json.loads(args.input_record)


    if not args.no_log:
        logger = InitLogger(logName=args.log_file,log_level=args.log_level)
    else:
        logger=None

    rhaegal = Rhaegal(rulesDir=args.rulesPath,logger=logger)

    
    mapper = None
    rd = Dracarys(rhaegal,mapper)

    
    if args.serve:
        Serve(rd)
        sys.exit()

    if args.input_file:
        ScanFiles(rd, files, args.output_file)
        sys.exit()

    output_file = open(args.output_file , 'w') if args.output_file else None 

    if args.input_record:
        for rule, record, matchedStr in rd.Scan(json_records=records):
            if output_file is None:
                print(json.dumps(record.EventData))
            else:
                output_file.write(json.dumps(record.EventData) + "\n")
    

    if output_file is not None:
        output_file.close()
        

