import requests
import json
import sys

IC_SYNC_DIR = sys.argv[1]
AWS_METADATA_IP = "169.254.169.254"


resp = requests.get('http://{0}/latest/dynamic/instance-identity/document'.format(AWS_METADATA_IP))
region = json.loads(resp.content)['region']

cron_string = "*/1 * * * * root AWS_DEFAULT_REGION={0} /usr/bin/env python /var/opt/teradata/ic_sync/sync.py\n".format(region)

with open("{0}/synccron".format(IC_SYNC_DIR), "w") as fp:
    fp.write(cron_string)
