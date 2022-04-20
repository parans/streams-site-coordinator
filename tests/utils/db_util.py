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

# Arrange
#@pytest.fixture
def con():
    """Connect to TD DB"""
    connect = teradatasql.connect(host=host_sys, user=user_name, password=pw)
    return connect

def create_table(con, ddl_statement, table_name):
    """Create Table"""
    # setup
    df = pd.read_sql(ddl_statement, con)
    print(df)

    # Validate tables
    df = pd.read_sql("SELECT tableName FROM DBC.TABLES WHERE TABLENAME='{}' AND DATABASENAME='{}'".format(table_name, user_name), con)
    rows = len(df)
    assert (rows == 1)

# @pytest.mark.table_cleanup
def drop_tables(con, table_name):
    """Drop Tables"""
    for tbl in drop_tables:
        df = pd.read_sql("DROP TABLE '{}'.'{}'".format(user_name, table_name), con)
        print(df)
