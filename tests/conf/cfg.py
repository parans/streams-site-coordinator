import configparser
import json
import os

config = {
    'db_host': '52.89.162.68',
    'db_user': 'scr',
    'db_password': 'scr',
    'dbc_password': 'dwpCLcy7ugbFU7P',
    'qgm_user': 'streams_user',
    'kafka_bootstrap_servers': 'pkc-pgq85.us-west-2.aws.confluent.cloud:9092',
    'kafka_sasl_username': '',
    'kafka_sasl_password': ''
}

# a simple function to read an array of configuration files into a config object
def read_config(cfg_files):
    config = {}
    if(cfg_files != None):
        # merges all files into a single config
        for cfg_file in cfg_files:
            print(cfg_file)
            if(os.path.exists(cfg_file)):
                with open(cfg_file, "r") as f:
                    config.update(json.load(f))
        return config

properties = read_config(['conf/properties.json'])