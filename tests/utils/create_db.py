import pytest
import pandas as pd
import teradatasql
from inspect import getsourcefile
import os.path
import sys

current_path = os.path.abspath(getsourcefile(lambda:0))
current_dir = os.path.dirname(current_path)
parent_dir = current_dir[:current_dir.rfind(os.path.sep)]

sys.path.insert(0, parent_dir)

from conf.sql_cfg import db_list
from conf.cfg import config

host_sys = config['db_host']
user_name = config['db_user']
pw = config['db_password']
dbc_password = config['dbc_password']

# Arrange
#@pytest.fixture
def dbc_con():
    """Connect to TD DB"""
    connect = teradatasql.connect(
        host=host_sys, user='dbc', password=dbc_password)
    return connect

#@pytest.mark.db_setup
def test_create_db(dbc_con):
    """Create DB"""
    for ddl in db_list:
        df = pd.read_sql(ddl, dbc_con)
        print(df)
