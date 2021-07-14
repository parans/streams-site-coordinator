import base64
import boto3
from botocore.exceptions import ClientError
from calendar import timegm
import errno
from hashlib import md5
from io import BytesIO
import json
from os.path import abspath, basename, dirname, isdir, isfile, join
from os import chdir, getpid, kill, makedirs, SEEK_END, unlink, walk
import re
import requests
from socket import gethostname
from subprocess import PIPE, Popen
from sys import maxsize
import syslog
import tarfile
from time import gmtime, sleep, strftime, strptime, time
import traceback
import yaml
import subprocess

abspath = abspath(__file__)
dname = dirname(abspath)
chdir(dname)


def seconds_string(s_string):
    if not s_string:
        return 0
    for suffix, multiple in [("sS", 1), ("mM", 60), ("hH", 3600), ("dD", 86400)]:
        if s_string[-1] in suffix:
            return int(s_string[:-1]) * multiple
    return int(s_string)


class Timeout(object):
    def __init__(self, duration):
        self.__start = time()
        self.__timeout = self.__start + duration

    def timed_out(self):
        return self.__timeout < time()

    def time_left_s(self):
        return max(0, self.__timeout - time())

    def run_time(self):
        return time() - self.__start


class PidFile(object):
    def __init__(self):
        self.__running_pid = 0
        if isfile("pidfile"):
            with open("pidfile", "r") as pf:
                self.__running_pid = int(pf.readline())

    def get_pid(self):
        return self.__running_pid

    def store_pid(self):
        self.__running_pid = getpid()
        with open("pidfile", "w") as pf:
            pf.write(str(self.__running_pid))

    def remove(self):
        try:
            unlink("pidfile")
        except:
            pass
        self.__running_pid = 0


class SingleInstance(object):
    class SingleInstanceExit(Exception):
        pass

    def __init__(self):
        self.__pid_file = PidFile()
        if self.__pid_file.get_pid() and self.running():
            syslog.syslog(
                syslog.LOG_INFO, "Instance is still running: {0}".format(self.__pid_file.get_pid()),
            )
            raise self.SingleInstanceExit()
        self.__pid_file.remove()
        self.__pid_file.store_pid()

    def running(self):
        try:
            kill(self.__pid_file.get_pid(), 0)
        except OSError:
            return False
        else:
            return True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if getpid() == self.__pid_file.get_pid():
            self.__pid_file.remove()


class Ec2Instance(object):

    __singleton = None

    def __init__(self):
        response = requests.get("http://169.254.169.254/latest/meta-data/instance-id")
        self.__instance_id = response.content
        self.__ec2_instance = boto3.resource("ec2").Instance(self.__instance_id)
        self.__tags = {}
        for tag in self.__ec2_instance.tags:
            self.__tags[tag["Key"]] = tag["Value"]

    @staticmethod
    def get_singleton():
        if not Ec2Instance.__singleton:
            Ec2Instance.__singleton = Ec2Instance()
        return Ec2Instance.__singleton

    def get_instance_id(self):
        return self.__instance_id

    def get_site_id(self):
        return self.__tags["ic:siteid"]

    def get_instance_name(self):
        return self.__tags["Name"]

    def get_teradata_type(self):
        return self.__tags["teradata:type"]

    def get_private_ip_address(self):
        return self.__ec2_instance.private_ip_address

    def get_pause_sync(self):
        self.__ec2_instance.reload()
        return "ic:pause_sync" in self.__tags

    def get_platform(self):
        command = "sudo /usr/sbin/dmidecode -s system-manufacturer"
        out = subprocess.Popen(command.split(), stdout=subprocess.PIPE).communicate()[0]
        if "Google" in out:
            return "GCP"
        elif "Amazon" in out or "Xen" in out:
            return "AWS"
        elif "Microsoft" in out:
            return "AZURE"
        else:
            return "DEFAULT"


class GetSecretLambda(object):

    __singleton = None

    def __init__(self):
        arn = _find_resource("GetSecretsLambda", Ec2Instance.get_singleton().get_site_id())
        self.__lambda_name = arn.split(":")[-1]
        self.__client = boto3.client("lambda")

    @staticmethod
    def get_singleton():
        if not GetSecretLambda.__singleton:
            GetSecretLambda.__singleton = GetSecretLambda()
        return GetSecretLambda.__singleton

    def invoke(self, secret_id):
        result = self.__client.invoke(FunctionName=self.__lambda_name, Payload=json.dumps({"SecretId": secret_id}))
        if 200 != result["StatusCode"]:
            syslog.syslog(
                syslog.LOG_ERR,
                "Failed to query secret: {0}, {1}".format(
                    secret_id, result["FunctionError"] if result.get("FunctionError") else result,
                ),
            )
            raise SystemExit(1)
        return json.loads(result["Payload"].read())


def _find_resource(tag_name, tag_value):
    client = boto3.session.Session().client("resourcegroupstaggingapi")
    result = client.get_resources(TagFilters=[{"Key": tag_name, "Values": [tag_value]}])
    mapping_list = result.get("ResourceTagMappingList")
    if not mapping_list or not len(mapping_list):
        Notify.get_singleton().notify_failed("Tag:{0}".format(tag_name), -1, "Resource not found")
        raise SystemExit(1)
    arn = mapping_list[0].get("ResourceARN")
    if not arn:
        raise SystemExit(1)
    return arn


class SyncState(object):
    __file = "cache.yml"
    TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

    # Root Properties
    SYNC_KEY = "sync_key"
    SYNC_RESULT = "sync_result"
    INSTANCE_ID = "instance_id"
    INSTANCE_NAME = "name"

    # Per package properties
    MD5 = "md5"
    HOSTNAME = "hostname"
    PRIVATE_IP = "private_ip"
    UPDATE_TIME = "update_time"
    VALIDATE_TIME = "validate_time"
    # FAILURE_TIME = "failure_time"
    SETUP_FAILURE_TIME = "setup_failure_time"
    VALIDATE_FAILURE_TIME = "validate_failure_time"
    ERROR_CONTEXT = "error_context"
    SECRET_MD5 = "secret_md5"
    RETRIES = "Retries"

    # Keywords
    SYNC_FAILED = "FAILED"
    SYNC_VALIDATION_ERRORS = "VALIDATION_ERRORS"
    SYNC_COMPLETE = "COMPLETE"
    SYNC_RETRY = "RETRY"

    def __init__(self, new_sync_key):
        self.__table = self.__get_table()
        self.__dirty = False
        self.__update_sync_key = False
        self.__sync_key = new_sync_key
        instance_id = Ec2Instance.get_singleton().get_instance_id()
        if isfile(self.__file):
            # upgrade path. Old sync kept its state in a local file. Move it to
            # the dynamodb
            with open(self.__file, "r") as fp:
                self.__state = yaml.load(fp)
                self.__state[self.INSTANCE_ID] = Ec2Instance.get_singleton().get_instance_id()
                self.flush()
                unlink(self.__file)
        result = self.__table.get_item(Key={self.INSTANCE_ID: Ec2Instance.get_singleton().get_instance_id()})
        self.__state = result.get("Item", {self.INSTANCE_ID: instance_id})
        self.__state[self.INSTANCE_NAME] = Ec2Instance.get_singleton().get_instance_name()
        old_sync_key = self.__state.get(self.SYNC_KEY)
        if new_sync_key != old_sync_key:
            syslog.syslog(
                syslog.LOG_INFO, "new key: {0}, old key: {1}".format(new_sync_key, old_sync_key),
            )

    def sync_key_change(self):
        return bool(self.__sync_key and self.__sync_key != self.__state.get(self.SYNC_KEY))

    def __md5(self, key, md5_key):
        value = self.__state.get(key)
        if not value:
            return None
        current_hostname = gethostname()
        current_ip = Ec2Instance.get_singleton().get_private_ip_address()
        if isinstance(value, dict):
            old_hostname = value.get("hostname", "")
            old_ip = value.get("private_ip", "")
            if current_hostname != old_hostname:
                syslog.syslog(
                    syslog.LOG_INFO,
                    "Hostname changed. Pkg: {0}, Was: {1}, Now: {2}".format(key, old_hostname, current_hostname),
                )
                return None
            if current_ip != old_ip:
                syslog.syslog(
                    syslog.LOG_INFO, "Private IP changed. Pkg: {0}, Was: {1}, Now: {2}".format(key, old_ip, current_ip),
                )
                return None
            return value.get(md5_key)
        else:  # backwards compatible, return None to trigger a new install and sync_state entry
            return None

    def package_md5(self, key):
        return self.__md5(key, self.MD5)

    def secret_md5(self, key):
        return self.__md5(key, self.SECRET_MD5)

    def package_retries(self, key):
        if key not in self.__state:
            return 0
        return self.__state[key].get(self.RETRIES) or 0

    def add_setup_success(self, key, package_md5, secret_md5):
        self.__dirty = True
        now = self.__get_now()
        self.__state[key] = {
            self.MD5: package_md5,
            self.SECRET_MD5: secret_md5,
            self.HOSTNAME: gethostname(),
            self.PRIVATE_IP: Ec2Instance.get_singleton().get_private_ip_address(),
            self.UPDATE_TIME: now,
            self.VALIDATE_TIME: now,
        }

    def add_retry(self, key, error_context):
        self.__dirty = True
        self.__state[key] = {
            self.HOSTNAME: gethostname(),
            self.PRIVATE_IP: Ec2Instance.get_singleton().get_private_ip_address(),
            self.ERROR_CONTEXT: error_context,
            self.RETRIES: self.package_retries(key) + 1,
        }
        self.__state[self.SYNC_RESULT] = self.SYNC_RETRY

    def add_setup_failure(self, key, error_context):
        self.__dirty = True
        self.__state[key] = {
            self.HOSTNAME: gethostname(),
            self.PRIVATE_IP: Ec2Instance.get_singleton().get_private_ip_address(),
            self.SETUP_FAILURE_TIME: self.__get_now(),
            self.ERROR_CONTEXT: error_context,
        }
        self.__state[self.SYNC_RESULT] = self.SYNC_FAILED

    def update_validated(self, key, success):
        self.__dirty = True
        now = self.__get_now()
        failed_at = self.__state[key].get(self.VALIDATE_FAILURE_TIME)
        if success:
            if failed_at:
                syslog.syslog(
                    syslog.LOG_INFO, "{0} failed validation recovered at: {1}".format(key, failed_at),
                )
            self.__state[key][self.VALIDATE_TIME] = now
            self.__state[key].pop(self.VALIDATE_FAILURE_TIME, None)
            self.__state[key].pop(self.ERROR_CONTEXT, None)
        else:
            if not failed_at:
                syslog.syslog(syslog.LOG_ERR, "{0} validation failed at: {1}".format(key, now))
            self.__state[key][self.VALIDATE_FAILURE_TIME] = now
            self.__state[key].pop(self.VALIDATE_TIME, None)

    def seconds_since_validate(self, key):
        entry = self.__state.get(key)
        if not entry:
            return maxsize  # max int
        validated = entry.get(self.VALIDATE_TIME)
        if not validated:
            return maxsize
        try:
            dt = strptime(validated, self.TIME_FORMAT)
        except:
            return maxsize
        return timegm(gmtime()) - timegm(dt)

    def has_failed(self, key):
        value = self.__state.get(key)
        if type(value) is dict:
            return value.get(self.SETUP_FAILURE_TIME)
        return False

    def has_validation_errors(self, key):
        value = self.__state.get(key)
        if type(value) is dict:
            return value.get(self.VALIDATE_FAILURE_TIME)
        return False

    def has_retry(self, key):
        value = self.__state.get(key)
        if type(value) is dict:
            return value.get(self.RETRIES)
        return False

    def all_success(self):
        for key in self.__state.keys():
            if self.has_failed(key) or self.has_retry(key):
                return False
        return True

    def _get_new_state(self):
        # constrain the loop below to moving down the indexes. Higher indexes
        # cannot change the current index. E.g. SYNC_FAILED is masked by
        # SYNC_RETRY
        state_priority = [
            self.SYNC_RETRY,
            self.SYNC_FAILED,
            self.SYNC_VALIDATION_ERRORS,
            self.SYNC_COMPLETE,
        ]
        state_index = len(state_priority) - 1

        def update_index(current, priority, value):
            new = priority.index(value)
            return new if new < current else current

        for key in self.__state.keys():
            if self.has_failed(key):
                state_index = update_index(state_index, state_priority, self.SYNC_FAILED)
            elif self.has_validation_errors(key):
                state_index = update_index(state_index, state_priority, self.SYNC_VALIDATION_ERRORS)
            elif self.has_retry(key):
                state_index = update_index(state_index, state_priority, self.SYNC_RETRY)
        return state_priority[state_index]

    def update_sync_state(self):
        self.__dirty = True
        self.__update_sync_key = True
        self.__state[self.SYNC_RESULT] = self._get_new_state()

    def flush(self):
        if not self.__dirty:
            return
        if self.__update_sync_key and self.__sync_key:
            self.__state[self.SYNC_KEY] = self.__sync_key
        # syslog.syslog(syslog.LOG_DEBUG, str(self.__state))
        self.__table.put_item(Item=self.__state)
        self.__dirty = False

    @staticmethod
    def __get_table():
        arn = _find_resource("SyncState", Ec2Instance.get_singleton().get_site_id())
        return boto3.session.Session().resource("dynamodb").Table(arn.split("/")[-1])

    def __get_now(self):
        return strftime(self.TIME_FORMAT, gmtime())

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.flush()


class PackageTable(object):
    PACKAGE = "Package"
    PATTERNS = "Patterns"
    VALIDATE = "Validate"
    SECRETS = "Secrets"
    ON_FAILURE = "OnFailure"
    PLATFORMS = "Platforms"

    class TableEntry(object):
        RETRY = "Retry"
        FAIL = "Fail"

        def __init__(self, raw_entry):
            self.package = raw_entry[PackageTable.PACKAGE]
            self.patterns = raw_entry[PackageTable.PATTERNS]
            self.secrets = raw_entry.get(PackageTable.SECRETS)
            self.validate_frequency = seconds_string(raw_entry.get(PackageTable.VALIDATE, ""))
            self.on_failure = raw_entry.get(PackageTable.ON_FAILURE)
            self.platform = raw_entry.get(PackageTable.PLATFORMS)

        def action_on_failure(self, retried):
            if not self.on_failure or self.on_failure.get(self.FAIL):
                return self.FAIL
            elif self.on_failure.get(self.RETRY):
                return self.RETRY if retried < self.on_failure[self.RETRY] else self.FAIL
            else:
                # Unknown OnFailure directive, default to stop
                return self.FAIL

    def __init__(self, file_name):
        self.__file_name = file_name
        self.__teradata_type = Ec2Instance.get_singleton().get_teradata_type()
        self.__yaml = yaml.load("")
        self.__iter = None

    def load(self, s3):
        self.__yaml = yaml.load(s3.file_body(self.__file_name))
        self.__iter = iter(self.__yaml)

    def __iter__(self):
        return self

    def next(self):
        return self.TableEntry(self.__iter.next())

    def match_platform(self, platforms):
        if platforms is None:
            return True
        platform_run = Ec2Instance.get_singleton().get_platform()
        if platform_run.upper() in map(str.upper, platforms):
            return True
        return False

    def should_install(self, patterns):
        for pattern in patterns:
            result = re.search(pattern, self.__teradata_type)
            if result and result.group(0):
                return True
        return False


class Installer(object):

    __IMAGE_REQUEST_FILE = "image.request"

    def __init__(self, target, package_md5, secret_md5, report_failure):
        self.__target = target
        self.__package_md5 = package_md5
        self.__secret_md5 = secret_md5
        self.__report_failure = report_failure
        self.__log_file = None

    def run(self):
        directory = self.__unpack()
        return self.__setup(directory)

    def validate(self):
        # Validate assume we have already called run and unpacked/installed
        directory = dirname(self.__target)
        return self.__validate(directory)

    @staticmethod
    def reset_image_requested(root_dir):
        for r, d, f in walk(root_dir):
            for directory in d:
                cache_dir = join(root_dir, directory)
                if isdir(cache_dir):
                    fn = join(cache_dir, Installer.__IMAGE_REQUEST_FILE)
                    if isfile(fn):
                        unlink(fn)

    @staticmethod
    def image_requested(root_dir):
        for r, d, f in walk(root_dir):
            for directory in d:
                cache_dir = join(root_dir, directory)
                if isfile(join(cache_dir, Installer.__IMAGE_REQUEST_FILE)):
                    syslog.syslog(syslog.LOG_INFO, "{0} requested an image".format(directory))
                    return True

    @staticmethod
    def create_image(root_dir):
        directory = join(root_dir, "sync_image_creation")
        mkdirs(directory)
        installer = Installer(directory, "", "", True)
        installer.__log_file = join(directory, "setup_log")
        return installer.__execute(
            ["/usr/bin/su", "-l", "-c", "/usr/local/bin/tdc-image --force --express"],
            directory=directory,
            timeout_s=30 * 60,
        )

    def __unpack(self):
        directory = dirname(self.__target)
        if tarfile.is_tarfile(self.__target):
            tar = tarfile.open(self.__target)
            tar.extractall(directory)
        return directory

    def __setup(self, directory):
        if not isfile(join(directory, "setup.sh")):
            return True
        self.__log_file = join(directory, "setup_log")
        return self.__execute("./setup.sh", directory=directory)

    def __validate(self, directory):
        if not isfile(join(directory, "validate.sh")):
            return True
        self.__log_file = join(directory, "validate_log")
        return self.__execute("./validate.sh", directory=directory)

    def __execute(self, args, directory=None, timeout_s=2 * 60 * 60):
        retcode = 0
        with open(self.__log_file, "w") as output:
            try:
                timeout = Timeout(timeout_s)
                pipe = Popen(args, stdout=output, stderr=output, cwd=directory)
                retcode = None
                while not timeout.timed_out():
                    retcode = pipe.poll()
                    if retcode is not None:
                        break
                    else:
                        sleep(2)
                if 0 == retcode:
                    return True
                elif retcode < 0:
                    output.write("{0} failed with signal: {1}\n".format(args, -retcode))
                elif retcode > 0:
                    output.write("{0} failed with return code: {1}\n".format(args, retcode))
                elif not retcode:
                    pipe.terminate()
                    output.write("{0} timed out after: {1}s\n".format(args, timeout_s))
            except OSError as e:
                output.write("{0} failed with OSError: {1}\n".format(args, e))
            output.flush()
        if self.__report_failure:
            Notify.get_singleton().notify_failed(
                "{0}:{1}".format(basename(self.__target), self.__package_md5),
                retcode,
                self.__output_to_string(self.__log_file),
            )
        return False

    def error_context(self):
        output = Popen(["tail", "-n", "10", self.__log_file], stdout=PIPE).communicate()[0]
        return output

    @staticmethod
    def __output_to_string(filename):
        with open(filename, "rb") as output:
            # read the last 512 bytes from the file to send as an error
            output.seek(0, SEEK_END)
            size = output.tell()
            output.seek(-min(size, 512), SEEK_END)
            return output.read()


def mkdirs(directory, mode=0777):
    try:
        makedirs(directory, mode)
    except OSError, err:
        if err.errno != errno.EEXIST or not isdir(directory):
            raise


def strip_ext(filename):
    if "." not in filename:
        return filename
    return filename.split(".")[0]


class Notify(object):

    __instance = None

    @staticmethod
    def get_singleton():
        if not Notify.__instance:
            Notify.__instance = Notify()
        return Notify.__instance

    @staticmethod
    def notify_installed(package_name, package_md5):
        syslog.syslog(
            syslog.LOG_INFO, "Package installed: {0}:{1}".format(package_name, package_md5),
        )

    @staticmethod
    def notify_failed(context, error_code, message):
        syslog.syslog(
            syslog.LOG_ERR, "Sync failure[{0}:{1}]: {2}".format(error_code, context, message),
        )

    @staticmethod
    def notify_all_packages(table, this_run, previous):
        syslog.syslog(
            syslog.LOG_INFO,
            "Packages installed ({0}): This run: {1}, previously: {2}".format(table, this_run, previous),
        )


class SyncS3(object):
    def __init__(self, session):
        self.__session = session
        self.__s3 = self.__session.resource("s3")
        arn = _find_resource("SyncBucket", Ec2Instance.get_singleton().get_site_id())
        self.__bucket_name = arn.split(":")[-1]
        self.__bucket = self.__s3.Bucket(self.__bucket_name)

    @property
    def bucket(self):
        return self.__bucket

    def fetch_file(self, sync_state, filename, directory=None):
        item = self.__s3.Object(self.__bucket_name, filename)
        try:
            item.load()
        except ClientError as e:
            raise SystemExit(e, "bucket: {0}, key: {1}.".format(self.__bucket_name, filename))
        destination = join(".", directory, filename) if directory else join(".", filename)
        if sync_state.package_md5(filename) == item.e_tag:
            return False, item.e_tag, destination
        syslog.syslog(syslog.LOG_INFO, "Fetching: {0}".format(filename))
        self.__bucket.download_file(filename, destination)
        return True, item.e_tag, destination

    def upload_file(self, filename):
        item = self.__s3.Object(self.__bucket_name, filename)
        try:
            item.load()
        except ClientError as e:
            syslog.syslog(syslog.LOG_INFO, "upload_file: no matching file in bucket")
            item = None
        with open(filename, "rb") as f:
            buffer = f.read()
            hasher = md5()
            hasher.update(buffer)
            if item and hasher.hexdigest() in item.e_tag:
                return False
            # This assume the filename is in the form dir/file, not something like:
            # ./dir/filename
            self.__bucket.put_object(Key=filename, Body=buffer, ContentMD5=base64.b64encode(hasher.digest()))
            syslog.syslog(
                syslog.LOG_INFO, "upload_file: {0}, {1}".format(filename, hasher.hexdigest()),
            )
        return True

    def file_exists(self, filename):
        item = self.__s3.Object(self.__bucket_name, filename)
        try:
            item.load()
        except ClientError:
            return False
        return True

    def file_body(self, filename):
        stream = BytesIO()
        self.__bucket.download_fileobj(filename, stream)
        return stream.getvalue()

    def sync_tables(self):
        return [o.key for o in self.__bucket.objects.all() if o.key.endswith(".yml")]


def _get_secret(secret_id):
    return GetSecretLambda.get_singleton().invoke(secret_id)


def _get_current_secret_md5(secrets):
    if not secrets:
        return None
    elements = list()
    for secret_id in secrets:
        for k, v in _get_secret(secret_id).iteritems():
            elements.append((k, v))
    if not elements:
        return None
    m = md5()
    for e in sorted(elements):
        m.update("{0}{1}".format(e[0], e[1]))
    return m.hexdigest()


def _process_table(s3, sync_state, table_name):
    installed = 0
    failed = 0
    old_installed = 0
    package_table = PackageTable(table_name)
    package_table.load(s3)
    for table_entry in package_table:
        if not package_table.match_platform(table_entry.platform):
            syslog.syslog(
                syslog.LOG_DEBUG,
                "Not installing due to platform {0} in package table doesnt match current platform".format(
                    table_entry.platform
                ),
            )
            continue
        if not package_table.should_install(table_entry.patterns):
            # syslog.syslog(syslog.LOG_DEBUG,
            #               "Not installing {0} due to package_table".format(table_entry.package))
            continue
        directory = join("cache", strip_ext(table_entry.package))
        mkdirs(directory)
        package_has_failed = sync_state.has_failed(table_entry.package)
        if package_has_failed and not sync_state.sync_key_change():
            # This package has already failed. Skip it unless the sync key has changed
            continue

        downloaded, package_md5, destination = s3.fetch_file(sync_state, table_entry.package, directory)
        current_secret_md5 = _get_current_secret_md5(table_entry.secrets)
        installer = Installer(
            destination,
            package_md5,
            current_secret_md5,
            not (package_has_failed or sync_state.has_validation_errors(table_entry.package)),
        )
        if not downloaded:
            # We've already installed this version of the package.
            # Validate if the timer has elapsed.
            # Verify secrets have not changed
            old_installed += 1
            if (
                not package_has_failed
                and table_entry.validate_frequency
                and table_entry.validate_frequency < sync_state.seconds_since_validate(table_entry.package)
            ):
                sync_state.update_validated(table_entry.package, installer.validate())
                continue
            elif current_secret_md5 == sync_state.secret_md5(table_entry.package):
                # No secret change, continue to next entry
                continue
            else:
                syslog.syslog(
                    syslog.LOG_INFO,
                    "Secret change: {0}, secret: {1}, old: {2}, current: {3}".format(
                        table_entry.package,
                        table_entry.secrets,
                        sync_state.secret_md5(table_entry.package),
                        current_secret_md5,
                    ),
                )
                # Fall through to installation to update new secret
                pass

        syslog.syslog(
            syslog.LOG_DEBUG, "Key: {0}, ETag: {1}".format(table_entry.package, package_md5),
        )
        if installer.run():
            Notify.get_singleton().notify_installed(table_entry.package, package_md5)
            sync_state.add_setup_success(table_entry.package, package_md5, current_secret_md5)
            installed += 1
        else:
            action_map = {
                PackageTable.TableEntry.RETRY: sync_state.add_retry,
                PackageTable.TableEntry.FAIL: sync_state.add_setup_failure,
            }
            action_map[table_entry.action_on_failure(sync_state.package_retries(table_entry.package))](
                table_entry.package, installer.error_context()
            )
            failed += 1
    if installed or failed:
        # Don't re-notify if only previous installations were found
        Notify.get_singleton().notify_all_packages(table_name, installed, old_installed)
    return installed, old_installed


def _process_tables(s3, sync_state):
    root_table = "sync_table.yml"
    _process_table(s3, sync_state, root_table)
    for table in sorted(s3.sync_tables()):
        if root_table != table:
            _process_table(s3, sync_state, table)
    sync_state.update_sync_state()


def _get_sync_key(s3):
    try:
        return s3.file_body("sync_key")
    except:
        pass
    return ""


def main():
    syslog.openlog("sync.py")

    try:
        session = boto3.session.Session()
        s3 = SyncS3(session)
        if s3.file_exists("pause"):
            syslog.syslog(syslog.LOG_INFO, "pause file present in bucket. Exiting")
            return
        with SingleInstance():
            s3_sync_key = _get_sync_key(s3)
            with SyncState(s3_sync_key) as sync_state:
                downloaded, md5, _ = s3.fetch_file(sync_state, "sync.py")
                if downloaded and md5 != sync_state.package_md5("sync.py"):
                    # only exit if the md5 has changed. It may just be a sync key change.
                    syslog.syslog(syslog.LOG_INFO, "Updated sync. Restarting")
                    sync_state.add_setup_success("sync.py", md5, None)
                    return
                if Ec2Instance.get_singleton().get_pause_sync():
                    syslog.syslog(syslog.LOG_INFO, "pause_sync instance tag present. Exiting")
                    return
                _process_tables(s3, sync_state)
                if Installer.image_requested("cache"):
                    if Installer.create_image("cache"):
                        Installer.reset_image_requested("cache")
                        syslog.syslog(syslog.LOG_INFO, "Created new system image")

            for r, d, f in walk("upload"):
                for filename in f:
                    s3.upload_file(join("upload", filename))

    except SingleInstance.SingleInstanceExit:
        return
    except BaseException as ex:
        Notify.get_singleton().notify_failed("{0}:{1}".format(__file__, "Exception"), 1, str(ex))
        for line in traceback.format_exc().splitlines():
            syslog.syslog(syslog.LOG_ERR, line)
        raise


if __name__ == "__main__":
    main()
