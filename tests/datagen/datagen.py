#!/usr/bin/env python3
from kafka import KafkaProducer
from json import dumps
from random import choice, random
from string import ascii_letters
from random import randint
from datetime import datetime
import time
import sys

from inspect import getsourcefile
import os.path


current_path = os.path.abspath(getsourcefile(lambda:0))
current_dir = os.path.dirname(current_path)
parent_dir = current_dir[:current_dir.rfind(os.path.sep)]

sys.path.insert(0, parent_dir)

from conf.topics_cfg import topic_list
from conf.cfg import config
import pytest
from confluent_kafka.admin import AdminClient, NewTopic

kafka_host = config['kafka_bootstrap_servers']
sasl_user = config['kafka_sasl_username']
sasl_pw = config['kafka_sasl_password']


TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def random_string(length):
    return ''.join(choice(ascii_letters) for _ in range(length))


def get_time(start='2021-06-30 05:07:51', end='2021-07-30 05:07:51'):
    stime = time.mktime(time.strptime(start, TIME_FORMAT))
    etime = time.mktime(time.strptime(end, TIME_FORMAT))
    ptime = stime + random() * (etime - stime)
    return time.strftime(TIME_FORMAT, time.localtime(ptime))


topic = str(sys.argv[1])
i = 1


def data_gen(rum_record):
    for _ in range(rum_record):
        record = {
            'vendor_id': i,
            #             'vendor_id': randint(0, 9999),
            'passenger_count': randint(0, 999999999),
            'store_and_fwd_flag': choice(['true', 'false']),
            'fare_amount': float(randint(999, 999999)/10000),
            'message_category': random_string(5),
            'message_body1': random_string(20),
            'message_body2': random_string(20),
            'message_body3': random_string(20),
            'message_body4': random_string(20),
            'message_body5': random_string(20),
            'message_body6': random_string(20),
            'message_body7': random_string(30),
            'message_status': random_string(5),
            'message_time': int(round(time.time() * 1000))
            # 'message_time': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        yield record


if __name__ == "__main__":
    pcount = 0
    try:
        kafka_producer = KafkaProducer(bootstrap_servers=kafka_host, linger_ms=5000, acks=0,
                                       security_protocol='SASL_SSL',
                                       sasl_mechanism='PLAIN',
                                       sasl_plain_username=sasl_user,
                                       sasl_plain_password=sasl_pw,
                                       ssl_check_hostname=False)
        for record in data_gen(2000000):
            kafka_producer.send(topic, dumps(record).encode())
            pcount += 1
            i += 1
            if 0 == (pcount % 10000):
                print("Produced", pcount)
                kafka_producer.flush()
        print("Produced", pcount)
        kafka_producer.flush()
    except Exception as error_obj:
        print("total produced:", pcount)
        print(error_obj)
        exit(1)
