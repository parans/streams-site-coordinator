import pytest
from inspect import getsourcefile
import os.path
import sys

current_path = os.path.abspath(getsourcefile(lambda:0))
current_dir = os.path.dirname(current_path)
sys.path.insert(0, current_dir)

from cfg import config

host_sys = config['db_host']
user_name = config['db_user']
pw = config['db_password']
qgm_usr = config['qgm_user']

DB = """
CREATE USER """+user_name+""" AS 
   PASSWORD="""+pw+""" 
   PERM = 100000000   
   SPOOL= 5000000000    
"""

GRANT_ACCESS = """ 
GRANT ALL ON sc_user TO """+qgm_usr+""";
"""

db_list = [DB, GRANT_ACCESS]