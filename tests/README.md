# Automation suite for testing Site Coordinator Functional and Integration tests

pytest framework for developing automated tests for Site Coordinator functionality

## Test Framework Layout

- requirements.txt: pip installs listed packages.
- cfg.py: all parameters needed for running tests.
- sql_cfg.py: Database and Table definitions needed for setup.
- topics_cfg.py: List of topics to be created.
- pytest.ini: List of test suites available
- setup: test suites for setup - creates database, tables and topics.
- api: add api tests, TBD.
- ec2: add ec2 specific tests, TBD.
  
## Test Suites

- db_setup: runs Teradata  Database setup, grants permission (as defined in sql.py)

## Data Generation

- Update `cfg.py` with Kafka host and credentials.
- Run datagen script from Tam as `python3 ./datagen/datagen.py topicName` 
(This works from EC2 jump box. On local run, fails to verify certificate "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable to get local issuer certificate (_ssl.c:1056)")

## Prep to run tests

1. create virtual env `python3 -m venv env`
2. activate virtual env `source env/bin/activate`
3. install dependencies `pip3 install -r requirements.txt`
4. cfg.py : update this to add parameters as necessary for the tests.
5. sql_cfg.py: update this if additional tables need to be created/dropped.
6. topics_cfg.py: update the list of topics to be created.
7. Create Database - `pytest -q test-utils/create_db.py`

### Run tests

There are many ways to run the tests.


1. As standalone tests

```shell
   pytest -q "test-utils/topic_util.py" -rP 
# or 
   py.test test-utils/topic_util.py -rP
   py.test test-utils/db_util.py -rP
```

2. All tests (every method beginning with "test_" gets executed)

```shell
    py.test
```
