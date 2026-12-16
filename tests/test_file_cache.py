# Test trying to multi-download the same file multiple times in the same call

################################################################################
# tests/test_file_cache.py
################################################################################

import atexit
import datetime
import os
from pathlib import Path
import platform
import re
import tempfile
import threading
import time
import uuid

import pytest

import filecache
from filecache import FileCache, FCPath

import filelock


ROOT_DIR = Path(__file__).resolve().parent.parent
TEST_FILES_DIR = ROOT_DIR / 'test_files'
EXPECTED_DIR = TEST_FILES_DIR / 'expected'

EXPECTED_FILENAMES = ('lorem1.txt',
                      'subdir1/subdir2a/binary1.bin',
                      'subdir1/lorem1.txt',
                      'subdir1/subdir2b/binary1.bin')
LIMITED_FILENAMES = EXPECTED_FILENAMES[0:2]

GS_TEST_BUCKET_ROOT = 'gs://rms-filecache-tests'
S3_TEST_BUCKET_ROOT = 's3://rms-filecache-tests'
HTTP_TEST_ROOT = 'https://storage.googleapis.com/rms-filecache-tests'
HTTP_INDEXABLE_TEST_ROOT = 'https://pds-rings.seti.org/holdings/volumes/COISS_1xxx/COISS_1001/document'
HTTP_GLOB_TEST_ROOT = 'https://pds-rings.seti.org/holdings/volumes/COISS_1xxx/COISS_1001'
CLOUD_PREFIXES = (GS_TEST_BUCKET_ROOT, S3_TEST_BUCKET_ROOT, HTTP_TEST_ROOT)

BAD_GS_TEST_BUCKET_ROOT = 'gs://bad-bucket-name-XXX'
BAD_S3_TEST_BUCKET_ROOT = 's3://bad-bucket-name-XXX'
BAD_HTTP_TEST_ROOT = 'http://pds-bad-domain-XXX.seti.org'
BAD_CLOUD_PREFIXES = (BAD_GS_TEST_BUCKET_ROOT, BAD_S3_TEST_BUCKET_ROOT,
                      BAD_HTTP_TEST_ROOT)
BAD_WRITABLE_CLOUD_PREFIXES = (BAD_GS_TEST_BUCKET_ROOT,
                               BAD_S3_TEST_BUCKET_ROOT)

GS_WRITABLE_TEST_BUCKET_ROOT = 'gs://rms-filecache-tests-writable'
GS_WRITABLE_TEST_BUCKET = 'rms-filecache-tests-writable'
S3_WRITABLE_TEST_BUCKET_ROOT = 's3://rms-filecache-tests-writable'
WRITABLE_CLOUD_PREFIXES = (GS_WRITABLE_TEST_BUCKET_ROOT, S3_WRITABLE_TEST_BUCKET_ROOT)

INDEXABLE_PREFIXES = (EXPECTED_DIR, HTTP_INDEXABLE_TEST_ROOT, GS_TEST_BUCKET_ROOT, S3_TEST_BUCKET_ROOT)
NON_HTTP_INDEXABLE_PREFIXES = (EXPECTED_DIR, GS_TEST_BUCKET_ROOT, S3_TEST_BUCKET_ROOT)
GLOB_PREFIXES = (EXPECTED_DIR, HTTP_GLOB_TEST_ROOT, GS_TEST_BUCKET_ROOT, S3_TEST_BUCKET_ROOT)

ALL_PREFIXES = (EXPECTED_DIR, GS_TEST_BUCKET_ROOT, S3_TEST_BUCKET_ROOT,
                HTTP_TEST_ROOT)

HTTP_ARCHSIS_LBL_MTIME = datetime.datetime(2010, 10, 4, 10, 51, 0,
                                           tzinfo=datetime.timezone.utc).timestamp()
HTTP_REPORT_DIR_MTIME = datetime.datetime(2010, 10, 4, 10, 51, 0,
                                          tzinfo=datetime.timezone.utc).timestamp()
HTTP_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 47, 58, 0,
                                      tzinfo=datetime.timezone.utc).timestamp()
HTTP_SUBDIR1_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 48, 2, 0,
                                              tzinfo=datetime.timezone.utc).timestamp()
GS_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 47, 58, 721000,
                                    tzinfo=datetime.timezone.utc).timestamp()
GS_SUBDIR1_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 48, 2, 719000,
                                            tzinfo=datetime.timezone.utc).timestamp()
S3_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 53, 0, 0,
                                    tzinfo=datetime.timezone.utc).timestamp()
S3_SUBDIR1_LORUM1_MTIME = datetime.datetime(2024, 10, 1, 1, 53, 1, 0,
                                            tzinfo=datetime.timezone.utc).timestamp()

if platform.system() == 'Windows':
    WINDOWS_PREFIX = 'c:'
    WINDOWS_SLASH = '/'
else:
    WINDOWS_PREFIX = ''
    WINDOWS_SLASH = ''


# This has to be first to clean up any global directory from a previous failed run
@pytest.mark.order(0)
def test_cleanup_global_dir():
    with FileCache(delete_on_exit=True):
        pass
    if 'FILECACHE_CACHE_ROOT' in os.environ:
        del os.environ['FILECACHE_CACHE_ROOT']


def _compare_to_expected_path(cache_path, filename):
    local_path = EXPECTED_DIR / filename
    mode = 'r'
    if filename.endswith('.bin'):
        mode = 'rb'
    with open(str(cache_path), mode) as fp:
        cache_data = fp.read()
    with open(str(local_path), mode) as fp:
        local_data = fp.read()
    assert cache_data == local_data


def _compare_to_expected_data(cache_data, filename):
    local_path = EXPECTED_DIR / filename
    mode = 'r'
    if filename.endswith('.bin'):
        mode = 'rb'
    with open(str(local_path), mode) as fp:
        local_data = fp.read()
    assert cache_data == local_data


def _copy_file(src_file, dest_file):
    with open(str(src_file), 'rb') as fp:
        data = fp.read()
    with open(str(dest_file), 'wb') as fp:
        fp.write(data)


class MyLogger:
    def __init__(self):
        self.messages = []

    def debug(self, msg, *args, **kwargs):
        self.messages.append(msg)

    def info(self, msg, *args, **kwargs):
        self.messages.append(f'INFO {msg}')

    def error(self, msg, *args, **kwargs):
        self.messages.append(f'ERROR {msg}')

    def has_prefix_list(self, prefixes):
        print('----------')
        print('\n'.join(self.messages))
        print(prefixes)
        for msg, prefix in zip(self.messages, prefixes):
            assert msg.strip(' ').startswith(prefix), (msg, prefix)


def test_logger():
    assert filecache.get_global_logger() is None
    # Global logger
    logger = MyLogger()
    filecache.set_global_logger(logger)
    assert filecache.get_global_logger() is logger
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        pfx.exists(EXPECTED_FILENAMES[0])
        pfx.exists('bad-filename')
        pfx.retrieve(EXPECTED_FILENAMES[0])
# Creating cache /tmp/.file_cache_424b280b-e62c-4582-8560-211f54cabc23
# Checking for existence: https://storage.googleapis.com/rms-filecache-tests/lorem1.txt
#   File exists
# Checking for existence: https://storage.googleapis.com/rms-filecache-tests/bad-filename
#   File does not exist
# Downloading https://storage.googleapis.com/rms-filecache-tests/lorem1.txt into /tmp/.file_cache_424b280b-e62c-4582-8560-211f54cabc23/http_storage.googleapis.com/rms-filecache-tests/lorem1.txt
# Cleaning up cache /tmp/.file_cache_424b280b-e62c-4582-8560-211f54cabc23
#   Removing lorem1.txt
#   Removing rms-filecache-tests
#   Removing http_storage.googleapis.com
#   Removing /tmp/.file_cache_424b280b-e62c-4582-8560-211f54cabc23
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Checking', 'File exists', 'Checking',
                            'File does not', 'Downloading', 'Deleting', 'Removing',
                            'Removing', 'Removing', 'Removing'])

    logger = MyLogger()
    filecache.set_global_logger(logger)
    with FileCache() as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        pfx.retrieve(EXPECTED_FILENAMES[0])
        fc.delete_cache()
# Creating cache_name cache /tmp/.file_cache_global
# Downloading https://storage.googleapis.com/rms-node-filecache-test-bucket/lorem1.txt to /tmp/.file_cache_global/http_storage.googleapis.com/rms-node-filecache-test-bucket/lorem1.txt
# Cleaning up cache /tmp/.file_cache_global
#   Removing lorem1.txt
#   Removing rms-node-filecache-test-bucket
#   Removing http_storage.googleapis.com
#   Removing /tmp/.file_cache_global
# Cleaning up cache /tmp/.file_cache_global
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Downloading', 'Deleting', 'Removing',
                            'Removing', 'Removing', 'Removing', 'Deleting'])
    logger.messages = []

    # Remove global logger
    filecache.set_global_logger(False)
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        pfx.retrieve(EXPECTED_FILENAMES[0])
    assert len(logger.messages) == 0

    # Specified logger
    logger = MyLogger()
    with FileCache(cache_name=None, logger=logger) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        pfx.retrieve(EXPECTED_FILENAMES[0])
        pfx.retrieve(EXPECTED_FILENAMES[0])
# Creating cache /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613
# Downloading https://storage.googleapis.com/rms-node-filecache-test-bucket//lorem1.txt to /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613/http_storage.googleapis.com/rms-node-filecache-test-bucket/lorem1.txt
# Accessing existing https://storage.googleapis.com/rms-node-filecache-test-bucket//lorem1.txt at /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613/http_storage.googleapis.com/rms-node-filecache-test-bucket/lorem1.txt
# Cleaning up cache /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613
#   Removing /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613/http_storage.googleapis.com/rms-node-filecache-test-bucket/lorem1.txt
#   Removing /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613/http_storage.googleapis.com/rms-node-filecache-test-bucket
#   Removing /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613/http_storage.googleapis.com
#   Removing /tmp/.file_cache_28d43982-dd49-493e-905d-9bcebd813613
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Downloading', 'Accessing', 'Deleting',
                            'Removing', 'Removing', 'Removing', 'Removing'])

    # Specified logger
    logger = MyLogger()
    with FileCache(cache_name=None, logger=logger) as fc:
        pfx = fc.new_path(EXPECTED_DIR)
        pfx.retrieve(EXPECTED_FILENAMES[0])
# Creating cache /tmp/.file_cache_63a1488e-6e9b-4fea-bb0c-3aaae655ec68
# Accessing local file lorem1.txt
# Cleaning up cache /tmp/.file_cache_63a1488e-6e9b-4fea-bb0c-3aaae655ec68
#   Removing /tmp/.file_cache_63a1488e-6e9b-4fea-bb0c-3aaae655ec68
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Retrieving', 'Deleting', 'Removing'])

    # Uploading
    logger = MyLogger()
    with FileCache(cache_name=None, logger=logger) as fc:
        new_path = f'{GS_WRITABLE_TEST_BUCKET_ROOT}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        local_path = pfx.get_local_path('test_file.txt')
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        pfx.upload('test_file.txt')
# Creating cache /tmp/.file_cache_e866e868-7d79-4a54-9b52-dc4df2fda819
# Returning local path for test_file.txt as /tmp/.file_cache_e866e868-7d79-4a54-9b52-dc4df2fda819/gs_rms-filecache-tests-writable/5bfef362-2ce1-49f9-beb9-4e96a8b747e6/test_file.txt
# Uploading /tmp/.file_cache_e866e868-7d79-4a54-9b52-dc4df2fda819/gs_rms-filecache-tests-writable/5bfef362-2ce1-49f9-beb9-4e96a8b747e6/test_file.txt to gs://rms-filecache-tests-writable/5bfef362-2ce1-49f9-beb9-4e96a8b747e6/test_file.txt
# Cleaning up cache /tmp/.file_cache_e866e868-7d79-4a54-9b52-dc4df2fda819
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Returning', 'Uploading', 'Deleting'])


def test_easy_logger(capsys):
    filecache.set_easy_logger()
    filecache.set_easy_logger()
    filecache.set_global_logger(None)
    filecache.set_easy_logger()
    filecache.set_easy_logger()
    filecache.set_easy_logger()
    with FileCache(cache_name=None) as fc:
        fc.get_local_path(f'{WINDOWS_PREFIX}/')
    if WINDOWS_PREFIX:
        assert 'Returning local path for c:/ as c:\\\n' in capsys.readouterr().out
    else:
        assert 'Returning local path for / as /\n' in capsys.readouterr().out
    filecache.set_global_logger(None)
    with FileCache(cache_name=None) as fc:
        fc.new_path('gs://test')
    assert capsys.readouterr().out == ''


def test_cache_name_none():
    fc1 = FileCache(cache_name=None)
    fc2 = FileCache(cache_name=None)
    fc3 = FileCache(cache_name=None)
    assert str(fc1.cache_dir) != str(fc2.cache_dir)
    assert str(fc2.cache_dir) != str(fc3.cache_dir)
    assert fc1.cache_dir.name.startswith('_filecache_')
    assert fc2.cache_dir.name.startswith('_filecache_')
    assert fc3.cache_dir.name.startswith('_filecache_')
    assert fc1.is_delete_on_exit
    assert fc2.is_delete_on_exit
    assert fc3.is_delete_on_exit
    fc1.delete_cache()
    fc2.delete_cache()
    fc3.delete_cache()
    assert not fc1.cache_dir.exists()
    assert not fc2.cache_dir.exists()
    assert not fc3.cache_dir.exists()


def test_cache_name_global():
    fc1 = FileCache(cache_name=None)
    fc2 = FileCache()
    fc3 = FileCache()
    assert str(fc1.cache_dir) != str(fc2.cache_dir)
    assert str(fc2.cache_dir) == str(fc3.cache_dir)
    assert fc1.cache_dir.name.startswith('_filecache_')
    assert fc2.cache_dir.name == '_filecache_global'
    assert fc3.cache_dir.name == '_filecache_global'
    assert fc1.is_delete_on_exit
    assert not fc2.is_delete_on_exit
    assert not fc3.is_delete_on_exit
    fc1.delete_cache()
    assert not fc1.cache_dir.exists()
    assert fc2.cache_dir.exists()
    fc2.delete_cache()
    assert not fc2.cache_dir.exists()
    assert not fc3.cache_dir.exists()
    fc3.delete_cache()
    assert not fc3.cache_dir.exists()


def test_cache_name_global_ctx():
    with FileCache(cache_name=None) as fc1:
        assert fc1.cache_dir.exists()
        with FileCache() as fc2:
            assert fc2.cache_dir.exists()
            with FileCache() as fc3:
                assert fc3.cache_dir.exists()
                assert str(fc1.cache_dir) != str(fc2.cache_dir)
                assert str(fc2.cache_dir) == str(fc3.cache_dir)
                assert fc1.cache_dir.name.startswith('_filecache_')
                assert fc2.cache_dir.name == '_filecache_global'
                assert fc3.cache_dir.name == '_filecache_global'
                assert fc1.is_delete_on_exit
                assert not fc2.is_delete_on_exit
                assert not fc3.is_delete_on_exit
            assert fc3.cache_dir.exists()
        assert fc2.cache_dir.exists()
    assert not fc1.cache_dir.exists()
    assert fc3.cache_dir.exists()
    fc3.delete_cache()
    assert not fc2.cache_dir.exists()
    assert not fc3.cache_dir.exists()


def test_cache_name_named():
    fc1 = FileCache(cache_name=None)
    fc2 = FileCache()
    fc3 = FileCache(cache_name='test')
    fc4 = FileCache(cache_name='test')
    assert str(fc1.cache_dir) != str(fc2.cache_dir)
    assert str(fc2.cache_dir) != str(fc3.cache_dir)
    assert str(fc3.cache_dir) == str(fc4.cache_dir)
    assert fc1.cache_dir.name.startswith('_filecache_')
    assert fc2.cache_dir.name == '_filecache_global'
    assert fc3.cache_dir.name == '_filecache_test'
    assert fc4.cache_dir.name == '_filecache_test'
    assert fc1.is_delete_on_exit
    assert not fc2.is_delete_on_exit
    assert not fc3.is_delete_on_exit
    fc1.delete_cache()
    assert not fc1.cache_dir.exists()
    assert fc2.cache_dir.exists()
    fc2.delete_cache()
    assert not fc2.cache_dir.exists()
    assert fc3.cache_dir.exists()
    assert fc4.cache_dir.exists()
    fc3.delete_cache()
    assert not fc3.cache_dir.exists()
    assert not fc4.cache_dir.exists()


def test_cache_name_bad():
    with pytest.raises(TypeError):
        FileCache(cache_name=5)
    with pytest.raises(ValueError):
        FileCache(cache_name='a/b')
    with pytest.raises(ValueError):
        FileCache(cache_name='a\\b')
    with pytest.raises(ValueError):
        FileCache(cache_name='/a')
    with pytest.raises(ValueError):
        FileCache(cache_name='\\a')


def test_cache_root_good():
    cwd = os.getcwd()
    fc4 = FileCache(cache_root='.', cache_name=None)
    fc5 = FileCache(cache_root=cwd, cache_name=None)
    assert str(fc4.cache_dir.parent) == str(fc5.cache_dir.parent)
    assert str(fc4.cache_dir.parent) == cwd
    assert str(fc5.cache_dir.parent) == cwd
    assert fc4.cache_dir.name.startswith('_filecache_')
    assert fc5.cache_dir.name.startswith('_filecache_')
    assert fc5.is_delete_on_exit
    assert fc5.is_delete_on_exit
    fc4.delete_cache()
    fc5.delete_cache()
    assert not fc4.cache_dir.exists()
    assert not fc5.cache_dir.exists()

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        cache_root = temp_dir / str(uuid.uuid4())  # Won't already exist
        assert not cache_root.exists()
        with FileCache(cache_root=cache_root, cache_name='test',
                       delete_on_exit=True):
            assert cache_root.exists()


def test_cache_root_bad():
    with pytest.raises(ValueError):
        FileCache(cache_root='\000')
    with pytest.raises(ValueError):
        FileCache(cache_root=EXPECTED_DIR / EXPECTED_FILENAMES[0])


def test_cache_root_env():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        cache_root = temp_dir / str(uuid.uuid4())  # Won't already exist
        cache_dir = cache_root / '_filecache_global'
        os.environ['FILECACHE_CACHE_ROOT'] = str(cache_root)
        with FileCache() as fc:
            assert fc.cache_dir == cache_dir
        del os.environ['FILECACHE_CACHE_ROOT']


def test_cache_nthreads_bad():
    with pytest.raises(ValueError):
        fc = FileCache(nthreads=-1)
    with pytest.raises(ValueError):
        fc = FileCache(nthreads=4.5)
    with FileCache() as fc:
        with pytest.raises(ValueError):
            fc.exists([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                      nthreads=-1)
        with pytest.raises(ValueError):
            fc.exists([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                      nthreads='fred')
        fc.exists([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                  nthreads=None)

        with pytest.raises(ValueError):
            fc.retrieve([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                        nthreads=-1)
        with pytest.raises(ValueError):
            fc.retrieve([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                        nthreads='fred')
        fc.retrieve([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                    nthreads=None)

        with pytest.raises(ValueError):
            fc.upload([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                      nthreads=-1)
        with pytest.raises(ValueError):
            fc.upload([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                      nthreads='fred')
        fc.upload([str(EXPECTED_DIR / EXPECTED_FILENAMES[0])],
                  nthreads=None)

        with pytest.raises(ValueError):
            fc.new_path(str(EXPECTED_DIR), nthreads=-1)
        with pytest.raises(ValueError):
            fc.new_path(str(EXPECTED_DIR), nthreads='fred')
        pfx = fc.new_path(str(EXPECTED_DIR), nthreads=None)

        with pytest.raises(ValueError):
            pfx.retrieve([EXPECTED_FILENAMES[0]], nthreads=-1)
        with pytest.raises(ValueError):
            pfx.retrieve([EXPECTED_FILENAMES[0]], nthreads='fred')
        pfx.retrieve([EXPECTED_FILENAMES[0]], nthreads=None)

        with pytest.raises(ValueError):
            pfx.upload([EXPECTED_FILENAMES[0]], nthreads=-1)
        with pytest.raises(ValueError):
            pfx.upload([EXPECTED_FILENAMES[0]], nthreads='fred')
        pfx.upload([EXPECTED_FILENAMES[0]], nthreads=None)

        with pytest.raises(ValueError):
            pfx = fc.new_path(str(EXPECTED_DIR), nthreads=-1)
        with pytest.raises(ValueError):
            pfx = fc.new_path(str(EXPECTED_DIR), nthreads='fred')

        with pytest.raises(ValueError):
            FCPath(str(EXPECTED_DIR), filecache=fc, nthreads=-1)
        with pytest.raises(ValueError):
            FCPath(str(EXPECTED_DIR), filecache=fc, nthreads='fred')


def test_prefix_bad():
    with FileCache(cache_name=None) as fc:
        with pytest.raises(TypeError):
            fc.new_path(5)
        FCPath(GS_TEST_BUCKET_ROOT, filecache=fc)
        FCPath(EXPECTED_DIR, filecache=fc)
        with pytest.raises(TypeError):
            FCPath(5, filecache=fc)

    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_exists_all_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        for filename in LIMITED_FILENAMES:
            assert fc.exists(f'{prefix}/{filename}')


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_exists_all_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        assert not fc.exists(f'{prefix}/nonexistent.txt')
        assert not fc.exists(f'{prefix}/a/b/c.txt')
        assert not fc.exists(f'{prefix}-bad/{EXPECTED_FILENAMES[0]}')


@pytest.mark.parametrize('cache_name', (None, 'test'))
def test_local_retr_good(cache_name):
    for pass_no in range(5):  # Make sure the expected dir doesn't get modified
        with FileCache(cache_name=cache_name) as fc:
            for filename in EXPECTED_FILENAMES:
                full_filename = f'{EXPECTED_DIR}/{filename}'
                path = fc.retrieve(full_filename)
                assert str(path).replace('\\', '/') == \
                    f'{EXPECTED_DIR}/{filename}'.replace('\\', '/')
                path = fc.retrieve(full_filename)
                assert str(path).replace('\\', '/') == \
                    f'{EXPECTED_DIR}/{filename}'.replace('\\', '/')
                _compare_to_expected_path(path, full_filename)
            # No files or directories in the cache
            assert len(list(fc.cache_dir.iterdir())) == 0
            fc.delete_cache()
            assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'test'))
def test_local_retr_pfx_good(cache_name):
    for pass_no in range(5):  # Make sure the expected dir doesn't get modified
        with FileCache(cache_name=cache_name) as fc:
            lf = fc.new_path(EXPECTED_DIR)
            assert lf.is_local()
            for filename in EXPECTED_FILENAMES:
                path = lf.retrieve(filename)
                assert str(path).replace('\\', '/') == \
                    f'{EXPECTED_DIR}/{filename}'.replace('\\', '/')
                path = lf.retrieve(filename)
                assert str(path).replace('\\', '/') == \
                    f'{EXPECTED_DIR}/{filename}'.replace('\\', '/')
                _compare_to_expected_path(path, filename)
            # No files or directories in the cache
            assert len(list(fc.cache_dir.iterdir())) == 0
            fc.delete_cache()
            assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'test'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud_retr_good(cache_name, prefix):
    with FileCache(cache_name=cache_name, anonymous=True) as fc:
        for filename in LIMITED_FILENAMES:
            assert fc.exists(f'{prefix}/{filename}')
            path = fc.retrieve(f'{prefix}/{filename}')
            assert fc.exists(f'{prefix}/{filename}')
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
            # Retrieving the same thing a second time should do nothing
            path = fc.retrieve(f'{prefix}/{filename}')
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'test'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud_retr_pfx_good(cache_name, prefix):
    with FileCache(cache_name=cache_name) as fc:
        pfx = fc.new_path(prefix, anonymous=True)
        assert not pfx.is_local()
        for filename in LIMITED_FILENAMES:
            path = pfx.retrieve(filename)
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
            # Retrieving the same thing a second time should do nothing
            path = pfx.retrieve(filename)
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'test'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud_retr_multi_good(cache_name, prefix):
    with FileCache(cache_name=cache_name, anonymous=True) as fc:
        for filename in LIMITED_FILENAMES:
            paths = fc.retrieve([f'{prefix}/{filename}'])
            assert len(paths) == 1
            path = paths[0]
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
            # Retrieving the same thing a second time should do nothing
            paths = fc.retrieve((f'{prefix}/{filename}',), nthreads=5, lock_timeout=5)
            assert len(paths) == 1
            path = paths[0]
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'test'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud_retr_multi_pfx_good(cache_name, prefix):
    with FileCache(cache_name=cache_name) as fc:
        pfx = FCPath(prefix, filecache=fc, anonymous=True, nthreads=4)
        for filename in LIMITED_FILENAMES:
            paths = pfx.retrieve((filename,))
            assert len(paths) == 1
            path = paths[0]
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
            # Retrieving the same thing a second time should do nothing
            paths = pfx.retrieve([filename], nthreads=5, lock_timeout=5)
            assert len(paths) == 1
            path = paths[0]
            assert str(path).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path, filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud2_retr_pfx_good(prefix):
    with FileCache(cache_name=None) as fc:
        # With two identical prefixes, it shouldn't matter which you use
        pfx1 = fc.new_path(prefix, anonymous=True)
        pfx2 = fc.new_path(prefix, anonymous=True)
        for filename in LIMITED_FILENAMES:
            path1 = pfx1.retrieve(filename)
            assert str(path1).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path1, filename)
            path2 = pfx2.retrieve(filename)
            assert str(path2).replace('\\', '/').endswith(filename)
            assert str(path1) == str(path2)
            _compare_to_expected_path(path2, filename)
        assert pfx1.upload_counter == 0
        assert pfx1.download_counter == len(LIMITED_FILENAMES)
        assert pfx2.upload_counter == 0
        assert pfx2.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud3_retr_pfx_good(prefix):
    # Multiple prefixes with different subdir prefixes
    with FileCache(cache_name=None) as fc:
        pfx1 = fc.new_path(prefix, anonymous=True)
        for filename in LIMITED_FILENAMES[1:]:
            subdirs, _, name = filename.rpartition('/')
            pfx2 = fc.new_path(f'{prefix}/{subdirs}', anonymous=True)
            path2 = pfx2.retrieve(name)
            assert pfx2.upload_counter == 0
            assert pfx2.download_counter == 1
            assert str(path2).replace('\\', '/').endswith(filename)
            _compare_to_expected_path(path2, filename)
            path1 = pfx1.retrieve(filename)
            assert str(path1) == str(path2)
        assert pfx1.upload_counter == 0
        assert pfx1.download_counter == 0
    assert not fc.cache_dir.exists()


def test_local_retr_bad():
    with FileCache(cache_name=None) as fc:
        with pytest.raises(ValueError):
            fc.retrieve('nonexistent.txt')
        with pytest.raises(FileNotFoundError):
            fc.retrieve(f'{WINDOWS_PREFIX}/nonexistent.txt')
    assert not fc.cache_dir.exists()
    with FileCache(cache_name=None) as fc:
        ret = fc.retrieve(f'{WINDOWS_PREFIX}/nonexistent.txt', exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
    assert not fc.cache_dir.exists()


def test_local_retr_pfx_bad():
    with FileCache(cache_name=None) as fc:
        lf = fc.new_path(EXPECTED_DIR)
        with pytest.raises(FileNotFoundError):
            lf.retrieve('nonexistent.txt')
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', BAD_CLOUD_PREFIXES)
def test_cloud_retr_bad(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True) as fc:
        with pytest.raises(ValueError):
            fc.retrieve(prefix, anonymous=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        with pytest.raises(FileNotFoundError):
            fc.retrieve(f'{prefix}/bogus-filename', anonymous=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        ret = fc.retrieve(f'{prefix}/bogus-filename', anonymous=True,
                          exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud2_retr_bad(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True) as fc:
        with pytest.raises(FileNotFoundError):
            fc.retrieve(f'{prefix}/bogus-filename', anonymous=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        ret = fc.retrieve(f'{prefix}/bogus-filename', anonymous=True,
                          exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', BAD_CLOUD_PREFIXES)
def test_cloud_retr_pfx_bad_1(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True) as fc:
        pfx = fc.new_path(prefix, anonymous=True)
        with pytest.raises(FileNotFoundError):
            pfx.retrieve('bogus-filename')
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
        ret = pfx.retrieve('bogus-filename', exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_cloud_retr_pfx_bad_2(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True) as fc:
        pfx = fc.new_path(prefix, anonymous=True)
        with pytest.raises(FileNotFoundError):
            pfx.retrieve('bogus-filename')
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
        ret = pfx.retrieve('bogus-filename', exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
    assert not fc.cache_dir.exists()


def test_multi_prefixes_retr():
    with FileCache(cache_name=None) as fc:
        prefixes = []
        # Different prefix should have different cache paths but all have the same
        # contents
        for prefix in CLOUD_PREFIXES:
            prefixes.append(fc.new_path(prefix, anonymous=True))
        for filename in EXPECTED_FILENAMES:
            paths = []
            for prefix in prefixes:
                paths.append(prefix.retrieve(filename))
            for i, path1 in enumerate(paths):
                for j, path2 in enumerate(paths):
                    if i == j:
                        continue
                    assert str(path1) != str(path2)
            for path in paths:
                _compare_to_expected_path(path, filename)
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', CLOUD_PREFIXES)
def test_multi_prefixes_cache_name_retr(prefix):
    with FileCache(delete_on_exit=True) as fc1:
        pfx1 = fc1.new_path(prefix, anonymous=True)
        paths1 = []
        for filename in EXPECTED_FILENAMES:
            paths1.append(pfx1.retrieve(filename))
        with FileCache() as fc2:
            pfx2 = fc2.new_path(prefix, anonymous=True)
            paths2 = []
            for filename in EXPECTED_FILENAMES:
                paths2.append(pfx2.retrieve(filename))
            for path1, path2 in zip(paths1, paths2):
                assert path1.exists()
                assert str(path1) == str(path2)
    assert not fc1.cache_dir.exists()
    assert not fc2.cache_dir.exists()


def test_exists_multi():
    with FileCache(cache_name=None, anonymous=True) as fc:
        filenames = ([EXPECTED_DIR / f for f in EXPECTED_FILENAMES] +
                     [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES] +
                     [f'{GS_TEST_BUCKET_ROOT}/{f}' for f in EXPECTED_FILENAMES] +
                     [f'{WINDOWS_PREFIX}/non-existent.txt'] +
                     [EXPECTED_DIR / f for f in EXPECTED_FILENAMES] +
                     [f'{BAD_HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[0]}'])
        expected = (([True] * len(EXPECTED_FILENAMES) * 3) +
                    [False] +
                    ([True] * len(EXPECTED_FILENAMES)) +
                    [False])
        assert fc.exists(filenames, nthreads=4) == expected
    assert not fc.cache_dir.exists()


def test_exists_multi_pfx():
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        filenames = list(EXPECTED_FILENAMES) + ['non-existent.txt']
        expected = ([True] * len(EXPECTED_FILENAMES)) + [False]
        assert pfx.exists(filenames, nthreads=4) == expected
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_local_path_multiple_slashes(prefix):
    with FileCache(cache_name=None) as fc:
        filenames = [f'{prefix}/{EXPECTED_FILENAMES[1]}',
                     f'{prefix}/{EXPECTED_FILENAMES[1].replace("/", "////")}']
        local_paths = fc.get_local_path(filenames)
        assert local_paths[0] == local_paths[1]


def test_local_path_multi():
    with FileCache(cache_name=None) as fc:
        filenames = [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES]
        http_root = HTTP_TEST_ROOT.replace('https://', 'http_')
        expected = [fc.cache_dir / f'{http_root}/{f}' for f in EXPECTED_FILENAMES]
        local_paths = fc.get_local_path(filenames)
        assert local_paths == expected


def test_local_path_multi_pfx():
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        http_root = HTTP_TEST_ROOT.replace('https://', 'http_')
        expected = [fc.cache_dir / f'{http_root}/{f}' for f in EXPECTED_FILENAMES]
        local_paths = pfx.get_local_path(EXPECTED_FILENAMES)
        assert local_paths == expected


def test_locking_1():
    with FileCache(delete_on_exit=True) as fc:
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        try:
            with pytest.raises(TimeoutError):
                fc.retrieve(f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[0]}', lock_timeout=0)
        finally:
            lock.release()
            lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


def test_locking_pfx_1():
    with FileCache(delete_on_exit=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=0)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        try:
            with pytest.raises(TimeoutError):
                pfx.retrieve(EXPECTED_FILENAMES[0])
        finally:
            lock.release()
            lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
    assert not fc.cache_dir.exists()


def test_locking_2():
    with FileCache(delete_on_exit=True) as fc:
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        assert isinstance(fc.retrieve(f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[0]}',
                                      lock_timeout=0, exception_on_fail=False),
                          TimeoutError)
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


def test_locking_pfx_2():
    with FileCache(delete_on_exit=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=0)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        assert isinstance(pfx.retrieve(EXPECTED_FILENAMES[0], exception_on_fail=False),
                          TimeoutError)
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 0
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 0
    assert not fc.cache_dir.exists()


def test_locking_3():
    with FileCache(cache_name=None) as fc:
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        fc.retrieve(f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[0]}',
                    lock_timeout=0)
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 1
    assert not fc.cache_dir.exists()


def test_locking_pfx_3():
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=0)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        pfx.retrieve(EXPECTED_FILENAMES[0])
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 1
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 1
    assert not fc.cache_dir.exists()


def test_locking_multi_1():
    with FileCache(delete_on_exit=True) as fc:
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        filenames = [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES]
        try:
            with pytest.raises(TimeoutError):
                fc.retrieve(filenames, lock_timeout=0)
        finally:
            lock.release()
            lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(EXPECTED_FILENAMES) - 1
    assert not fc.cache_dir.exists()


def test_locking_multi_pfx_1():
    with FileCache(delete_on_exit=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=0)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        try:
            with pytest.raises(TimeoutError):
                pfx.retrieve(EXPECTED_FILENAMES)
        finally:
            lock.release()
            lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(EXPECTED_FILENAMES) - 1
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(EXPECTED_FILENAMES) - 1
    assert not fc.cache_dir.exists()


def test_locking_multi_2():
    with FileCache(delete_on_exit=True) as fc:
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        filenames = [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES]
        ret = fc.retrieve(filenames, exception_on_fail=False, lock_timeout=0)  # multi
        assert isinstance(ret[0], TimeoutError)
        for r in ret[1:]:
            assert isinstance(r, Path)
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 3
    assert not fc.cache_dir.exists()


def test_locking_multi_pfx_2():
    with FileCache(delete_on_exit=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=0)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    EXPECTED_FILENAMES[0])
        local_path = fc.cache_dir / filename
        lock_path = fc._lock_path(local_path)
        lock = filelock.FileLock(lock_path, timeout=0)
        lock.acquire()
        ret = pfx.retrieve(EXPECTED_FILENAMES, exception_on_fail=False)  # multi
        assert isinstance(ret[0], TimeoutError)
        for r in ret[1:]:
            assert isinstance(r, Path)
        lock.release()
        lock_path.unlink(missing_ok=True)
        assert fc.upload_counter == 0
        assert fc.download_counter == 3
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 3
    assert not fc.cache_dir.exists()


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='Uses POSIX fcntl for stale-lock simulation')
def test_stale_lock_single():
    """A stale lock (file exists, no flock held) must not block a single-file retrieve.

    We simulate a stale lock by acquiring the flock with raw fcntl, then releasing
    only the flock (leaving the lock file on disk) before the retrieve.  On the
    next call, filelock should acquire the lock immediately because no process
    holds it.
    """
    import fcntl

    with FileCache(delete_on_exit=True) as fc:
        filename = EXPECTED_FILENAMES[0]
        local_path = (fc.cache_dir /
                      (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' + filename))
        lock_path = fc._lock_path(local_path)
        lock_path.parent.mkdir(parents=True, exist_ok=True)

        # Create and hold the lock via raw fcntl so we can release the flock without
        # deleting the file (simulating a process that crashed).
        fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

        # Release the flock but keep the file -- this is the "stale lock" state.
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)

        # The lock file exists, but nobody holds the flock.  The retrieve must
        # succeed rather than raising a TimeoutError.
        path = fc.retrieve(f'{HTTP_TEST_ROOT}/{filename}', lock_timeout=0)
        assert isinstance(path, Path)
        assert path.is_file()
        _compare_to_expected_path(path, filename)
        assert fc.download_counter == 1
        assert fc.upload_counter == 0


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='Uses POSIX fcntl for stale-lock simulation')
def test_stale_lock_multi():
    """A stale lock must not permanently block multi-file retrieval.

    We hold the flock for the first file from a background thread, trigger the
    multi-file download (which puts file[0] into wait_to_appear), then simulate
    a crash by releasing only the flock (but not deleting the lock file) while
    the wait loop is running.  The stale-lock detection code must steal the lock
    and complete the download without timing out.

    Race-condition guarantee: the background thread uses a threading.Event to
    synchronise so that the flock is released only after the main thread's
    retrieve call has entered the wait_to_appear loop.  Because only one process
    can win the flock race, the main thread is guaranteed to be the sole
    downloader of file[0] after stealing the stale lock.
    """
    import fcntl

    with FileCache(delete_on_exit=True) as fc:
        filename0 = EXPECTED_FILENAMES[0]
        local_path0 = (fc.cache_dir /
                       (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' + filename0))
        lock_path0 = fc._lock_path(local_path0)
        lock_path0.parent.mkdir(parents=True, exist_ok=True)

        # Phase-control events
        flock_held = threading.Event()   # signalled once the raw flock is held
        flock_release = threading.Event()  # signalled when the "crash" should happen

        def holder_thread() -> None:
            """Hold the flock until told to "crash", then release without cleanup."""
            fd = os.open(str(lock_path0), os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            flock_held.set()
            flock_release.wait()
            # Simulate crash: release flock, leave file on disk.
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

        t = threading.Thread(target=holder_thread, daemon=True)
        t.start()
        assert flock_held.wait(timeout=5), 'holder thread never acquired flock'

        results: list[list[Path]] = []
        exc_holder: list[Exception] = []

        def do_retrieve() -> None:
            try:
                filenames = [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES]
                ret = fc.retrieve(filenames, lock_timeout=15)
                results.append(ret)  # type: ignore[arg-type]
            except Exception as e:
                exc_holder.append(e)

        retrieve_thread = threading.Thread(target=do_retrieve, daemon=True)
        retrieve_thread.start()

        # Wait until all non-blocked files have downloaded and retrieve_thread is
        # still alive — at that point it must be blocked in the wait_to_appear loop.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if (fc.download_counter == len(EXPECTED_FILENAMES) - 1 and
                    retrieve_thread.is_alive()):
                break
            time.sleep(0.01)
        else:
            pytest.fail('retrieve never reached the blocked/stale-lock state')

        # Signal the holder to "crash" -- releases flock, keeps the lock file.
        flock_release.set()
        t.join(timeout=5)
        assert not t.is_alive(), 'holder thread did not finish'

        retrieve_thread.join(timeout=20)
        assert not retrieve_thread.is_alive(), 'retrieve thread timed out (stale lock not recovered)'

        assert not exc_holder, f'retrieve raised: {exc_holder[0]}'
        assert results, 'retrieve returned no result'
        for r in results[0]:
            assert isinstance(r, Path), f'Expected Path, got {r!r}'
        assert fc.download_counter == len(EXPECTED_FILENAMES)
        assert fc.upload_counter == 0


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='Uses POSIX fcntl for stale-lock simulation')
def test_stale_lock_multi_pfx():
    """Same as test_stale_lock_multi but exercised through the FCPath interface."""
    import fcntl

    with FileCache(delete_on_exit=True) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT, lock_timeout=15)
        filename0 = EXPECTED_FILENAMES[0]
        local_path0 = (fc.cache_dir /
                       (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' + filename0))
        lock_path0 = fc._lock_path(local_path0)
        lock_path0.parent.mkdir(parents=True, exist_ok=True)

        flock_held = threading.Event()
        flock_release = threading.Event()

        def holder_thread() -> None:
            fd = os.open(str(lock_path0), os.O_RDWR | os.O_CREAT, 0o644)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            flock_held.set()
            flock_release.wait()
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

        t = threading.Thread(target=holder_thread, daemon=True)
        t.start()
        assert flock_held.wait(timeout=5), 'holder thread never acquired flock'

        results: list[list[Path]] = []
        exc_holder: list[Exception] = []

        def do_retrieve() -> None:
            try:
                ret = pfx.retrieve(EXPECTED_FILENAMES)
                results.append(ret)  # type: ignore[arg-type]
            except Exception as e:
                exc_holder.append(e)

        retrieve_thread = threading.Thread(target=do_retrieve, daemon=True)
        retrieve_thread.start()

        # Wait until all non-blocked files have downloaded and retrieve_thread is
        # still alive — at that point it must be blocked in the wait_to_appear loop.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if (fc.download_counter == len(EXPECTED_FILENAMES) - 1 and
                    retrieve_thread.is_alive()):
                break
            time.sleep(0.01)
        else:
            pytest.fail('retrieve never reached the blocked/stale-lock state')

        flock_release.set()
        t.join(timeout=5)
        assert not t.is_alive()

        retrieve_thread.join(timeout=20)
        assert not retrieve_thread.is_alive(), 'retrieve thread timed out (stale lock not recovered)'

        assert not exc_holder, f'retrieve raised: {exc_holder[0]}'
        assert results
        for r in results[0]:
            assert isinstance(r, Path)
        assert fc.download_counter == len(EXPECTED_FILENAMES)
        assert fc.upload_counter == 0


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='A read-only directory mode does not stop file creation')
@pytest.mark.skipif(hasattr(os, 'geteuid') and os.geteuid() == 0,
                    reason='root can create files in a read-only directory')
def test_locking_read_only_dir_single():
    """A lock file that cannot be created raises its PermissionError (single file)."""
    with FileCache(cache_name=None, mp_safe=True) as fc:
        url = f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[0]}'
        lock_path = fc._lock_path(fc.get_local_path(url))
        lock_dir = lock_path.parent
        lock_dir.chmod(0o555)
        try:
            with pytest.raises(PermissionError, match=re.escape(lock_path.name)):
                fc.retrieve(url)
        finally:
            lock_dir.chmod(0o755)
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='A read-only directory mode does not stop file creation')
@pytest.mark.skipif(hasattr(os, 'geteuid') and os.geteuid() == 0,
                    reason='root can create files in a read-only directory')
def test_locking_read_only_dir_multi():
    """A lock file that cannot be created raises its PermissionError (multiple files)."""
    with FileCache(cache_name=None, mp_safe=True) as fc:
        urls = [f'{HTTP_TEST_ROOT}/{f}' for f in EXPECTED_FILENAMES]
        # Create every parent directory now, so that only the lock can fail
        local_paths = fc.get_local_path(urls)
        lock_path = fc._lock_path(local_paths[0])
        lock_dir = lock_path.parent
        lock_dir.chmod(0o555)
        try:
            with pytest.raises(PermissionError, match=re.escape(lock_path.name)):
                fc.retrieve(urls)
        finally:
            lock_dir.chmod(0o755)
        assert fc.download_counter == 0
    assert not fc.cache_dir.exists()


@pytest.fixture
def fake_storage(tmp_path):
    """Point fake:// at an empty directory for one test, and always point it back."""
    from filecache import FileCacheSourceFake

    orig_storage = FileCacheSourceFake.get_default_storage_dir()
    storage = tmp_path / 'remote'
    try:
        FileCacheSourceFake.set_default_storage_dir(storage)
        yield storage
    finally:
        FileCacheSourceFake.set_default_storage_dir(orig_storage)


def _make_fake_remote_files(storage_dir, bucket, count, mtime=None):
    """Create `count` files in a fake:// bucket and return their URLs."""
    bucket_dir = storage_dir / bucket
    bucket_dir.mkdir(parents=True)
    for n in range(count):
        path = bucket_dir / f'f{n:04d}.txt'
        path.write_text(str(n))
        if mtime is not None:
            os.utime(path, (mtime, mtime))
    return [f'fake://{bucket}/f{n:04d}.txt' for n in range(count)]


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='Windows has no RLIMIT_NOFILE')
def test_retrieve_multi_locked_batch_larger_than_open_file_limit(fake_storage):
    # A cold batch in a shared (locked) cache used to hold one lock file open per file
    # for the whole batch, so a batch larger than the open-file limit always failed
    # with EMFILE
    import resource

    urls = _make_fake_remote_files(fake_storage, 'many-files', 400)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    with FileCache(None, mp_safe=True) as fc:
        open_now = len(os.listdir('/proc/self/fd' if os.path.isdir('/proc/self/fd')
                                  else '/dev/fd'))
        # Room for what is open now and a few download threads, but not for 400 lock
        # files at once. The soft limit can't be raised above the hard one.
        limit = open_now + 100
        if hard != resource.RLIM_INFINITY and hard < limit:
            pytest.skip(f'the hard open-file limit ({hard}) leaves no room to test')
        resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
        try:
            paths = fc.retrieve(urls, nthreads=4, exception_on_fail=False)
        finally:
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
        assert all(isinstance(p, Path) for p in paths), \
            [p for p in paths if not isinstance(p, Path)][:3]
        assert [p.read_text() for p in paths] == [str(n) for n in range(400)]
        assert fc.download_counter == 400
        assert not list(fc.cache_dir.rglob(f'{FileCache._LOCK_PREFIX}*'))


def test_retrieve_multi_locked_holds_at_most_one_group_of_locks(fake_storage, monkeypatch):
    urls = _make_fake_remote_files(fake_storage, 'grouped', 50)
    monkeypatch.setattr(FileCache, '_lock_group_size', classmethod(lambda cls, n: 8))
    held = set()
    peak = [0]
    real_acquire = filelock.BaseFileLock.acquire
    real_release = filelock.BaseFileLock.release

    def acquire(self, *args, **kwargs):
        ret = real_acquire(self, *args, **kwargs)
        held.add(self.lock_file)
        peak[0] = max(peak[0], len(held))
        return ret

    def release(self, *args, **kwargs):
        # filelock also calls release when a lock object is garbage collected
        held.discard(self.lock_file)
        return real_release(self, *args, **kwargs)

    monkeypatch.setattr(filelock.BaseFileLock, 'acquire', acquire)
    monkeypatch.setattr(filelock.BaseFileLock, 'release', release)
    with FileCache(None, mp_safe=True) as fc:
        paths = fc.retrieve(urls, nthreads=2)
        assert len(paths) == 50
    # One group of locks at a time, never the whole batch
    assert peak[0] == 8
    assert not held


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='Windows has no RLIMIT_NOFILE')
@pytest.mark.parametrize(('soft_limit', 'nthreads', 'expected'), [
    (4096, 8, 128),     # plenty of descriptors: the cap
    (4096, 200, 400),   # many threads: twice nthreads
    (1000, 200, 250),   # a quarter of the limit
    (100, 8, 25),
    (2, 8, 1),          # never less than one
    (None, 8, 128),     # unlimited
    (None, 200, 400),
])
def test_lock_group_size(monkeypatch, soft_limit, nthreads, expected):
    import resource

    limit = resource.RLIM_INFINITY if soft_limit is None else soft_limit
    monkeypatch.setattr(resource, 'getrlimit',
                        lambda which: (limit, resource.RLIM_INFINITY))
    assert FileCache._lock_group_size(nthreads) == expected


def test_lock_group_size_without_a_limit(monkeypatch):
    # Where the limit can't be read, the group is the cap or twice nthreads
    import builtins
    real_import = builtins.__import__

    def no_resource(name, *args, **kwargs):
        if name == 'resource':
            raise ImportError('no resource module here')
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, '__import__', no_resource)
    assert FileCache._lock_group_size(8) == 128
    assert FileCache._lock_group_size(100) == 200


def test_retrieve_multi_locked_lock_failure_is_a_per_file_result(fake_storage, monkeypatch):
    # With exception_on_fail=False, a lock that can't be created is that file's result,
    # like a failed download, rather than an exception that ends the whole call. The
    # error is injected: a read-only directory doesn't stop a privileged process.
    urls = _make_fake_remote_files(fake_storage, 'bucket', 2)
    real_acquire = filelock.BaseFileLock.acquire

    def acquire(self, *args, **kwargs):
        if self.lock_file.endswith('f0000.txt'):
            raise PermissionError(f'Permission denied: {self.lock_file!r}')
        return real_acquire(self, *args, **kwargs)

    monkeypatch.setattr(filelock.BaseFileLock, 'acquire', acquire)
    with FileCache(None, mp_safe=True) as fc:
        local_paths = fc.get_local_path(urls)
        rets = fc.retrieve(urls, exception_on_fail=False)
        assert isinstance(rets[0], PermissionError)
        assert rets[1] == local_paths[1]
        assert rets[1].read_text() == '1'
        with pytest.raises(PermissionError):
            fc.retrieve(urls[0])


def _download_leaves_its_own_mtime(monkeypatch):
    """Make fake:// downloads leave the download time, as an HTTP download does.

    The fake source copies with shutil.copy2, which keeps the source's time and would
    hide a missing stamp.
    """
    from filecache import FileCacheSourceFake

    real_retrieve = FileCacheSourceFake.retrieve

    def retrieve(self, sub_path, local_path, *args, **kwargs):
        ret = real_retrieve(self, sub_path, local_path, *args, **kwargs)
        os.utime(local_path, (5, 5))
        return ret

    monkeypatch.setattr(FileCacheSourceFake, 'retrieve', retrieve)


def test_retrieve_multi_locked_sets_mtime_before_releasing_the_lock(
        fake_storage, monkeypatch):
    # In a time-sensitive cache, each download gets its source's modification time
    # while its lock is held, so it can't later land on a newer copy someone else has
    # downloaded once the lock was released
    urls = _make_fake_remote_files(fake_storage, 'stamped', 5, mtime=1_000_000)
    _download_leaves_its_own_mtime(monkeypatch)
    mtimes_at_release = {}
    real_release_locks = FileCache._release_locks

    def release_locks(self, lock_list):
        for lock_path, _ in lock_list:
            local_path = lock_path.parent / lock_path.name[len(FileCache._LOCK_PREFIX):]
            mtimes_at_release[local_path.name] = local_path.stat().st_mtime
        return real_release_locks(self, lock_list)

    monkeypatch.setattr(FileCache, '_release_locks', release_locks)
    with FileCache(None, mp_safe=True, time_sensitive=True) as fc:
        paths = fc.retrieve(urls)
        assert [p.stat().st_mtime for p in paths] == [1_000_000] * 5
    assert mtimes_at_release == {f'f{n:04d}.txt': 1_000_000 for n in range(5)}


def test_retrieve_multi_locked_restamps_a_file_another_process_downloaded(
        fake_storage, monkeypatch):
    # The other process may not be time-sensitive and may have left the download
    # time, so a time-sensitive retrieval gives the file its source's time
    urls = _make_fake_remote_files(fake_storage, 'peer', 2, mtime=1_000_000)
    with FileCache(None, mp_safe=True, time_sensitive=True) as fc:
        local_paths = fc.get_local_path(urls)
        lock_path = fc._lock_path(local_paths[0])
        locked = threading.Event()

        def peer_download():
            # A filelock lock belongs to the thread that took it, so this thread both
            # takes and releases it
            peer_lock = filelock.FileLock(lock_path, timeout=0)
            peer_lock.acquire()
            locked.set()
            time.sleep(0.5)
            local_paths[0].write_text('0')
            os.utime(local_paths[0], (5, 5))
            peer_lock.release()
            lock_path.unlink(missing_ok=True)

        peer = threading.Thread(target=peer_download)
        peer.start()
        try:
            assert locked.wait(10)
            paths = fc.retrieve(urls)
        finally:
            peer.join()
        assert [p.stat().st_mtime for p in paths] == [1_000_000] * 2


def test_retrieve_multi_locked_continues_after_a_file_cannot_be_stamped(
        fake_storage, monkeypatch):
    # A file removed between its download and its stamp fails alone; the groups
    # after it are still downloaded
    urls = _make_fake_remote_files(fake_storage, 'vanish', 3, mtime=1_000_000)
    monkeypatch.setattr(FileCache, '_lock_group_size', classmethod(lambda cls, n: 1))
    real_stamp = FileCache._stamp_download

    def stamp(self, ret, source_time):
        if isinstance(ret, Path) and ret.name == 'f0000.txt':
            raise FileNotFoundError(f'{ret} was removed')
        return real_stamp(self, ret, source_time)

    monkeypatch.setattr(FileCache, '_stamp_download', stamp)
    with FileCache(None, mp_safe=True, time_sensitive=True) as fc:
        rets = fc.retrieve(urls, exception_on_fail=False)
        assert isinstance(rets[0], FileNotFoundError)
        assert [p.read_text() for p in rets[1:]] == ['1', '2']
    # With exception_on_fail, the failure is raised once the batch is done
    with FileCache(None, mp_safe=True, time_sensitive=True) as fc:
        with pytest.raises(FileNotFoundError, match='do not exist'):
            fc.retrieve(urls)
        assert fc.get_local_path(urls[2]).read_text() == '2'


def test_retrieve_multi_locked_two_urls_translated_to_one_source_file(fake_storage):
    # Two URLs that url_to_url maps to the same source file still have their own local
    # copies, and each copy gets its own result and the source modification time
    _make_fake_remote_files(fake_storage, 'shared', 1, mtime=1_000_000)

    def translate(scheme, remote, path):
        return 'fake://shared/f0000.txt' if remote == 'alias' else None

    urls = ['fake://alias/one.txt', 'fake://alias/two.txt']
    with FileCache(None, mp_safe=True, time_sensitive=True, url_to_url=translate) as fc:
        rets = fc.retrieve(urls)
        assert rets == fc.get_local_path(urls)
        assert [p.read_text() for p in rets] == ['0', '0']
        assert [p.stat().st_mtime for p in rets] == [1_000_000, 1_000_000]


@pytest.mark.parametrize('exception_on_fail', [False, True])
def test_retrieve_multi_locked_lock_recheck_that_cannot_open(
        fake_storage, monkeypatch, exception_on_fail):
    # A file locked elsewhere whose lock file can't be opened on the re-check is a
    # failure of that file, as in the first lock pass
    urls = _make_fake_remote_files(fake_storage, 'recheck', 2)
    real_acquire = filelock.BaseFileLock.acquire
    calls = []

    def acquire(self, *args, **kwargs):
        if self.lock_file.endswith('f0000.txt'):
            calls.append(self.lock_file)
            if len(calls) == 1:
                raise filelock.Timeout(self.lock_file)
            raise PermissionError(f'Permission denied: {self.lock_file!r}')
        return real_acquire(self, *args, **kwargs)

    monkeypatch.setattr(filelock.BaseFileLock, 'acquire', acquire)
    with FileCache(None, mp_safe=True) as fc:
        local_paths = fc.get_local_path(urls)
        fc._lock_path(local_paths[0]).write_text('')   # held, as far as the first pass knows
        if exception_on_fail:
            with pytest.raises(PermissionError):
                fc.retrieve(urls)
        else:
            rets = fc.retrieve(urls, exception_on_fail=False)
            assert isinstance(rets[0], PermissionError)
            assert rets[1].read_text() == '1'
        fc._lock_path(local_paths[0]).unlink()


def test_retrieve_multi_locked_survives_a_failed_modification_time(
        fake_storage, monkeypatch):
    # A time that can't be looked up is unknown; with exception_on_fail=False it must
    # not reach os.utime as an exception and end the whole retrieval
    urls = _make_fake_remote_files(fake_storage, 'no-time', 3, mtime=1_000_000)
    _download_leaves_its_own_mtime(monkeypatch)
    real_modification_time = FileCache.modification_time

    def modification_time(self, url, *args, **kwargs):
        rets = real_modification_time(self, url, *args, **kwargs)
        if isinstance(rets, list):
            rets[1] = ConnectionError('metadata service unavailable')
        return rets

    monkeypatch.setattr(FileCache, 'modification_time', modification_time)
    with FileCache(None, mp_safe=True, time_sensitive=True) as fc:
        paths = fc.retrieve(urls, exception_on_fail=False)
        assert all(isinstance(p, Path) for p in paths)
        assert [p.stat().st_mtime for p in paths] == [1_000_000, 5, 1_000_000]


def test_release_locks_releases_every_lock_when_one_fails(tmp_path):
    # One lock file that can't be removed must not leave the others held
    from unittest.mock import MagicMock

    with FileCache(None) as fc:
        bad_path = MagicMock()
        bad_path.unlink.side_effect = PermissionError('read-only')
        bad_lock = MagicMock()
        bad_lock.release.side_effect = RuntimeError('already gone')
        good_path = tmp_path / 'lock'
        good_path.write_text('')
        good_lock = MagicMock()
        fc._release_locks([(bad_path, bad_lock), (good_path, good_lock)])
        bad_path.unlink.assert_called_once()
        good_lock.release.assert_called_once()
        assert not good_path.exists()


def test_cleanup_locking_bad():
    logger = MyLogger()
    with FileCache(cache_name=None, logger=logger) as fc:
        local_path = fc.get_local_path('gs://test/test.txt')
        with open(local_path.parent / f'{fc._LOCK_PREFIX}{local_path.name}', 'w') as fp:
            fp.write('A')
    logger.has_prefix_list(['INFO Creating', '', '', '', '', '', '', '', '',
                            'Returning', 'Deleting', 'ERROR Deleting',
                            'Removing', 'Removing', 'Removing'])
    with FileCache(cache_name=None) as fc:
        local_path = fc.get_local_path('gs://test/test.txt')
        with open(local_path.parent / f'{fc._LOCK_PREFIX}{local_path.name}', 'w') as fp:
            fp.write('A')


def test_bad_cache_dir():
    with pytest.raises(ValueError):
        with FileCache(cache_name=None) as fc:
            orig_cache_dir = fc._cache_dir
            fc._cache_dir = '/bogus/path/not/a/filecache'
    fc._cache_dir = orig_cache_dir
    fc.delete_cache()
    assert not fc.cache_dir.exists()


def test_double_delete():
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        for filename in LIMITED_FILENAMES:
            pfx.retrieve(filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)
        filename = (HTTP_TEST_ROOT.replace('https://', 'http_') + '/' +
                    LIMITED_FILENAMES[0])
        path = fc.cache_dir / filename
        path.unlink()
    assert not fc.cache_dir.exists()

    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        for filename in LIMITED_FILENAMES:
            pfx.retrieve(filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()  # Test double delete
        assert not fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()
        for filename in LIMITED_FILENAMES:
            pfx.retrieve(filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)*2
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)*2
        assert fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()

    with FileCache() as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        for filename in LIMITED_FILENAMES:
            pfx.retrieve(filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)
        fc.delete_cache()  # Test double clean_up
        assert not fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()
        for filename in LIMITED_FILENAMES:
            pfx.retrieve(filename)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(LIMITED_FILENAMES)*2
        assert pfx.upload_counter == 0
        assert pfx.download_counter == len(LIMITED_FILENAMES)*2
        assert fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()
        fc.delete_cache()
        assert not fc.cache_dir.exists()


def test_open_context_read():
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT + '/' + LIMITED_FILENAMES[0])
        with pfx.open('r') as fp:
            cache_data = fp.read()
        assert fc.upload_counter == 0
        assert fc.download_counter == 1
        assert pfx.upload_counter == 0
        assert pfx.download_counter == 1
        _compare_to_expected_data(cache_data, LIMITED_FILENAMES[0])
    assert not fc.cache_dir.exists()


def test_delete_on_exit():
    with FileCache(delete_on_exit=True) as fc1:
        with FileCache() as fc2:
            assert fc1.cache_dir == fc2.cache_dir
        assert os.path.exists(fc1.cache_dir)
    assert not os.path.exists(fc1.cache_dir)
    assert not os.path.exists(fc2.cache_dir)

    with FileCache(None, delete_on_exit=True) as fc1:
        with FileCache(None) as fc2:
            assert fc1.cache_dir != fc2.cache_dir
        assert os.path.exists(fc1.cache_dir)
        assert not os.path.exists(fc2.cache_dir)
    assert not os.path.exists(fc1.cache_dir)
    assert not os.path.exists(fc2.cache_dir)


def test_local_upl_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            local_path = fc.get_local_path(str(temp_dir / 'dir1/test_file.txt'),
                                           create_parents=False)
            assert not local_path.parent.is_dir()
            local_path = fc.get_local_path(str(temp_dir / 'dir1/test_file.txt'))
            assert local_path.parent.is_dir()
            assert local_path == (temp_dir / 'dir1/test_file.txt')
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
            assert fc.upload(f'{temp_dir}/dir1/test_file.txt') == local_path
            assert os.path.exists(temp_dir / 'dir1/test_file.txt')
        assert os.path.exists(temp_dir / 'dir1/test_file.txt')
    assert not os.path.exists(temp_dir / 'dir1/test_file.txt')


def test_local_upl_pfx_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir)
            local_path = pfx.get_local_path('dir1/test_file.txt',
                                            create_parents=False)
            assert not local_path.parent.is_dir()
            local_path = pfx.get_local_path('dir1/test_file.txt')
            assert local_path.parent.is_dir()
            assert local_path == (temp_dir / 'dir1/test_file.txt')
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
            assert pfx.upload('dir1/test_file.txt') == local_path
            assert os.path.exists(temp_dir / 'dir1/test_file.txt')
        assert os.path.exists(temp_dir / 'dir1/test_file.txt')
    assert not os.path.exists(temp_dir / 'dir1/test_file.txt')


def test_local_upl_ctx():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with FileCache(cache_name=None) as fc:
            with fc.open(str(temp_dir / 'dir1/test_file.txt'), 'wb') as fp2:
                with open(str(EXPECTED_DIR / EXPECTED_FILENAMES[0]), 'rb') as fp1:
                    fp2.write(fp1.read())
            assert os.path.exists(temp_dir / 'dir1/test_file.txt')
        assert os.path.exists(temp_dir / 'dir1/test_file.txt')
    assert not os.path.exists(temp_dir / 'dir1/test_file.txt')


def test_local_upl_pfx_ctx():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir / 'dir1/test_file.txt')
            with pfx.open('wb') as fp2:
                with open(EXPECTED_DIR / EXPECTED_FILENAMES[0], 'rb') as fp1:
                    fp2.write(fp1.read())
            assert os.path.exists(temp_dir / 'dir1/test_file.txt')
        assert os.path.exists(temp_dir / 'dir1/test_file.txt')
    assert not os.path.exists(temp_dir / 'dir1/test_file.txt')


def test_local_upl_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with FileCache(cache_name=None) as fc:
            with pytest.raises(FileNotFoundError):
                fc.upload(temp_dir / 'XXXXXX.XXX')
        with FileCache(cache_name=None) as fc:
            ret = fc.upload(temp_dir / 'XXXXXX.XXX', exception_on_fail=False)
            assert isinstance(ret, FileNotFoundError)


def test_local_upl_pfx_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir)
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir)
            with pytest.raises(FileNotFoundError):
                pfx.upload('XXXXXX.XXX')
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir)
            ret = pfx.upload('XXXXXX.XXX', exception_on_fail=False)
            assert isinstance(ret, FileNotFoundError)


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        local_path = fc.get_local_path(f'{new_path}/test_file.txt')
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        assert fc.upload(f'{new_path}/test_file.txt') == local_path
        assert fc.download_counter == 0
        assert fc.upload_counter == 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_pfx_good(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        local_path = pfx.get_local_path('test_file.txt')
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        assert pfx.upload('test_file.txt') == local_path
        assert fc.download_counter == 0
        assert fc.upload_counter == 1
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_bad_1(prefix):
    with FileCache(cache_name=None) as fc:
        with pytest.raises(FileNotFoundError):
            fc.upload(f'{prefix}/{uuid.uuid4()}/XXXXXXXXX.xxx',
                      anonymous=True)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        ret = fc.upload(f'{prefix}/{uuid.uuid4()}/XXXXXXXXX.xxx',
                        anonymous=True, exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_pfx_bad_1(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        with pytest.raises(FileNotFoundError):
            pfx.upload('XXXXXXXXX.xxx')
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0
        ret = pfx.upload('XXXXXXXXX.xxx', exception_on_fail=False)
        assert isinstance(ret, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', BAD_WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_bad_2(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        filename = 'test_file.txt'
        local_path = fc.get_local_path(f'{new_path}/{filename}')
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        with pytest.raises(Exception) as e:
            fc.upload(f'{new_path}/{filename}', anonymous=True)
        assert not isinstance(e.type, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        ret = fc.upload(f'{new_path}/{filename}', anonymous=True,
                        exception_on_fail=False)
        assert isinstance(ret, Exception)
        assert not isinstance(e, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', BAD_WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_pfx_bad_2(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        filename = 'test_file.txt'
        local_path = pfx.get_local_path(filename)
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        with pytest.raises(Exception) as e:
            pfx.upload(filename)
        assert not isinstance(e.type, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0
        ret = pfx.upload(filename, exception_on_fail=False)
        assert not isinstance(e, FileNotFoundError)
        assert isinstance(ret, Exception)
        assert not isinstance(e, FileNotFoundError)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0
    assert not fc.cache_dir.exists()


def test_complex_read_write():
    pfx_name = f'{GS_WRITABLE_TEST_BUCKET_ROOT}/{uuid.uuid4()}'
    with FileCache(cache_name=None, anonymous=True) as fc:
        with fc.open(f'{pfx_name}/test_file.txt', 'wb') as fp:
            fp.write(b'A')
        with fc.open(f'{pfx_name}/test_file.txt', 'ab') as fp:
            fp.write(b'B')
        with fc.open(f'{pfx_name}/test_file.txt', 'rb') as fp:
            res = fp.read()
        assert res == b'AB'
        assert fc.download_counter == 0
        assert fc.upload_counter == 2
    with FileCache(cache_name=None, anonymous=True) as fc:
        with fc.open(f'{pfx_name}/test_file.txt', 'rb') as fp:
            res = fp.read()
        assert res == b'AB'
        assert fc.download_counter == 1
        assert fc.upload_counter == 0


def test_complex_read_write_pfx():
    pfx_name = f'{GS_WRITABLE_TEST_BUCKET_ROOT}/{uuid.uuid4()}'
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(pfx_name + '/test_file.txt')
        with pfx.open('wb') as fp:
            fp.write(b'A')
        with pfx.open('ab') as fp:
            fp.write(b'B')
        with pfx.open('rb') as fp:
            res = fp.read()
        assert res == b'AB'
        assert fc.download_counter == 0
        assert fc.upload_counter == 2
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 2
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(pfx_name + '/test_file.txt')
        with pfx.open('rb') as fp:
            res = fp.read()
        assert res == b'AB'
        assert fc.download_counter == 1
        assert fc.upload_counter == 0
        assert pfx.download_counter == 1
        assert pfx.upload_counter == 0


def test_complex_retr_multi_1():
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Retrieve a couple of local files one at a time
        fc.retrieve(EXPECTED_DIR / EXPECTED_FILENAMES[0])
        fc.retrieve(EXPECTED_DIR / EXPECTED_FILENAMES[1])
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        # Now retrieve all the local files
        paths = fc.retrieve([str(EXPECTED_DIR / x) for x in EXPECTED_FILENAMES])
        assert len(paths) == len(EXPECTED_FILENAMES)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0


@pytest.mark.parametrize('cache_name', (None, 'global'))
def test_complex_retr_multi_2(cache_name):
    with FileCache(cache_name=cache_name, delete_on_exit=True, anonymous=True) as fc:
        # Retrieve various cloud files one at a time
        fc.retrieve(f'{GS_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[1]}')
        fc.retrieve(f'{S3_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[1]}')
        fc.retrieve(f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[2]}')
        fc.retrieve(f'{S3_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[2]}')
        fc.retrieve(EXPECTED_DIR / EXPECTED_FILENAMES[3])
        assert fc.download_counter == 4
        assert fc.upload_counter == 0
        # Now try to retrieve them all at once
        full_paths = []
        expected_paths = []
        for prefix in ALL_PREFIXES:
            prefix = str(prefix)
            for filename in EXPECTED_FILENAMES:
                full_paths.append(f'{prefix}/{filename}')
                full_filename = (prefix
                                 .replace('https://', 'http_')
                                 .replace('gs://', 'gs_')
                                 .replace('s3://', 's3_')) + '/' + filename
                if '://' in prefix:
                    full_filename = str(fc.cache_dir / full_filename)
                expected_paths.append(full_filename)
        local_paths = fc.retrieve(full_paths)
        for lp, ep in zip(local_paths, expected_paths):
            assert str(lp).replace('\\', '/') == ep.replace('\\', '/')
        assert fc.download_counter == len(ALL_PREFIXES) * len(EXPECTED_FILENAMES) - 4


@pytest.mark.parametrize('cache_name', (None, 'global'))
def test_complex_retr_multi_3(cache_name):
    with FileCache(cache_name=cache_name, delete_on_exit=True, anonymous=True) as fc:
        # Retrieve various cloud files one at a time
        fc.retrieve(f'{GS_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[1]}')
        fc.retrieve(f'{S3_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[1]}')
        fc.retrieve(f'{HTTP_TEST_ROOT}/{EXPECTED_FILENAMES[2]}')
        fc.retrieve(f'{S3_TEST_BUCKET_ROOT}/{EXPECTED_FILENAMES[2]}')
        fc.retrieve(EXPECTED_DIR / EXPECTED_FILENAMES[3])
        assert fc.download_counter == 4
        assert fc.upload_counter == 0
        # Now try to retrieve them all at once
        full_paths = []
        expected_paths = []
        for filename in EXPECTED_FILENAMES:  # Flipped from above
            for prefix in ALL_PREFIXES:
                prefix = str(prefix)
                full_paths.append(f'{prefix}/{filename}')
                full_filename = (prefix
                                 .replace('https://', 'http_')
                                 .replace('gs://', 'gs_')
                                 .replace('s3://', 's3_')) + '/' + filename
                if '://' in prefix:
                    full_filename = str(fc.cache_dir / full_filename)
                expected_paths.append(full_filename)
        local_paths = fc.retrieve(full_paths)
        for lp, ep in zip(local_paths, expected_paths):
            assert str(lp).replace('\\', '/') == ep.replace('\\', '/')
        assert fc.download_counter == len(ALL_PREFIXES) * len(EXPECTED_FILENAMES) - 4


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_complex_retr_multi_4(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True, anonymous=True) as fc:
        # Retrieve some cloud files with a bad name included
        full_paths = [f'{prefix}/{filename}' for filename in EXPECTED_FILENAMES]
        full_paths = [f'{prefix}/nonexistent.txt'] + full_paths
        with pytest.raises(FileNotFoundError):
            local_paths = fc.retrieve(full_paths, exception_on_fail=True)
        local_paths = fc.retrieve(full_paths, exception_on_fail=False)
        assert isinstance(local_paths[0], FileNotFoundError)
        # Make sure everything else got downloaded
        for path in full_paths[1:]:
            local_path = fc.get_local_path(path)
            assert local_path.exists()
        if '://' in str(prefix):
            assert fc.download_counter == len(EXPECTED_FILENAMES)
        else:
            assert fc.download_counter == 0
        assert fc.upload_counter == 0


def test_complex_retr_multi_pfx_1():
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(str(EXPECTED_DIR))
        # Retrieve a couple of local files one at a time
        pfx.retrieve(EXPECTED_FILENAMES[0])
        pfx.retrieve(EXPECTED_FILENAMES[1])
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        # Now retrieve all the local files
        paths = pfx.retrieve(EXPECTED_FILENAMES)
        assert len(paths) == len(EXPECTED_FILENAMES)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0


@pytest.mark.parametrize('cache_name', (None, 'global'))
def test_complex_retr_multi_pfx_2(cache_name):
    with FileCache(cache_name=cache_name, delete_on_exit=True, anonymous=True) as fc:
        # Retrieve various cloud files one at a time in random order
        pfx_gs = fc.new_path(GS_TEST_BUCKET_ROOT)
        pfx_s3 = fc.new_path(S3_TEST_BUCKET_ROOT)
        pfx_http = fc.new_path(HTTP_TEST_ROOT)
        pfx_local = fc.new_path(EXPECTED_DIR)
        gs_path1a = pfx_gs.retrieve(EXPECTED_FILENAMES[0])
        lc_path1a = pfx_local.retrieve(EXPECTED_FILENAMES[3])
        gs_path2a = pfx_gs.retrieve(EXPECTED_FILENAMES[2])
        s3_path1a = pfx_s3.retrieve(EXPECTED_FILENAMES[1])
        ht_path1a = pfx_http.retrieve(EXPECTED_FILENAMES[2])
        s3_path2a = pfx_s3.retrieve(EXPECTED_FILENAMES[2])
        ht_path2a = pfx_http.retrieve(EXPECTED_FILENAMES[3])
        lc_path2a = pfx_local.retrieve(EXPECTED_FILENAMES[1])
        assert fc.download_counter == 6
        assert fc.upload_counter == 0
        assert pfx_gs.download_counter == 2
        assert pfx_gs.upload_counter == 0
        assert pfx_s3.download_counter == 2
        assert pfx_s3.upload_counter == 0
        assert pfx_http.download_counter == 2
        assert pfx_http.upload_counter == 0
        # Retrieve them in bulk and compare paths
        gs_path1b, gs_path2b = pfx_gs.retrieve([EXPECTED_FILENAMES[0],
                                                EXPECTED_FILENAMES[2]])
        s3_path1b, s3_path2b = pfx_s3.retrieve([EXPECTED_FILENAMES[1],
                                                EXPECTED_FILENAMES[2]])
        ht_path1b, ht_path2b = pfx_http.retrieve([EXPECTED_FILENAMES[2],
                                                  EXPECTED_FILENAMES[3]])
        lc_path1b, lc_path2b = pfx_local.retrieve([EXPECTED_FILENAMES[3],
                                                   EXPECTED_FILENAMES[1]])
        assert gs_path1a == gs_path1b
        assert gs_path2a == gs_path2b
        assert s3_path1a == s3_path1b
        assert s3_path2a == s3_path2b
        assert ht_path1a == ht_path1b
        assert ht_path2a == ht_path2b
        assert lc_path1a == lc_path1b
        assert lc_path2a == lc_path2b
        assert fc.download_counter == 6
        assert fc.upload_counter == 0
        assert pfx_gs.download_counter == 2
        assert pfx_gs.upload_counter == 0
        assert pfx_s3.download_counter == 2
        assert pfx_s3.upload_counter == 0
        assert pfx_http.download_counter == 2
        assert pfx_http.upload_counter == 0


@pytest.mark.parametrize('cache_name', (None, 'global'))
@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_complex_retr_multi_pfx_3(cache_name, prefix):
    with FileCache(cache_name=cache_name, delete_on_exit=True, anonymous=True) as fc:
        # Retrieve some cloud files with a bad name included
        pfx = fc.new_path(prefix)
        clean_prefix = str(prefix).replace('\\', '/').rstrip('/')
        assert str(pfx) == clean_prefix
        full_paths = ['nonexistent.txt'] + list(EXPECTED_FILENAMES)
        with pytest.raises(FileNotFoundError):
            local_paths = pfx.retrieve(full_paths, exception_on_fail=True)
        local_paths = pfx.retrieve(full_paths, exception_on_fail=False)
        assert isinstance(local_paths[0], FileNotFoundError)
        # Make sure everything else got downloaded
        for path in full_paths[1:]:
            local_path = pfx.get_local_path(path)
            assert local_path.exists()
        if '://' in str(prefix):
            assert fc.download_counter == len(EXPECTED_FILENAMES)
            assert pfx.download_counter == len(EXPECTED_FILENAMES)
        else:
            assert fc.download_counter == 0
            assert pfx.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.upload_counter == 0


def test_local_upl_multi_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            paths = [f'dir1/test_file{x}' for x in range(10)]
            local_paths = [fc.get_local_path(str(temp_dir / x)) for x in paths]
            local_paths_str = [str(x) for x in local_paths]
            for lp in local_paths:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
            ret = fc.upload(local_paths_str, nthreads=4)
            assert ret == local_paths
            for lp in local_paths:
                assert lp.is_file()
            assert fc.download_counter == 0
            assert fc.upload_counter == 0
        for lp in local_paths:
            assert lp.is_file()
    for lp in local_paths:
        assert not lp.is_file()


def test_local_upl_multi_pfx_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir, nthreads=2)
            paths = [f'dir1/test_file{x}' for x in range(10)]
            local_paths = [pfx.get_local_path(x) for x in paths]
            for lp in local_paths:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
            ret = pfx.upload(paths, nthreads=4)
            assert ret == local_paths
            for lp in local_paths:
                assert lp.is_file()
            assert fc.download_counter == 0
            assert fc.upload_counter == 0
            assert pfx.download_counter == 0
            assert pfx.upload_counter == 0
        for lp in local_paths:
            assert lp.is_file()
    for lp in local_paths:
        assert not lp.is_file()


def test_local_upl_multi_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).resolve()
        with FileCache(cache_name=None) as fc:
            local_path = fc.get_local_path(str(temp_dir / 'dir1/test_file.txt'))
            assert local_path == (temp_dir / 'dir1/test_file.txt')
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
            with pytest.raises(FileNotFoundError):
                fc.upload([str(local_path),
                           str(temp_dir / 'XXXXXX.XXX')])
        assert fc.download_counter == 0
        assert fc.upload_counter == 0


def test_local_upl_multi_pfx_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).resolve()
        with FileCache(cache_name=None) as fc:
            pfx = fc.new_path(temp_dir)
            local_path = fc.get_local_path(str(temp_dir / 'dir1/test_file.txt'))
            assert local_path == (temp_dir / 'dir1/test_file.txt')
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
            with pytest.raises(FileNotFoundError):
                pfx.upload(['dir1/test_file.txt',
                            'XXXXXX.XXX'])
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_complex_upl_multi_1(prefix):
    new_path = f'{prefix}/{uuid.uuid4()}'
    full_paths = []
    with FileCache(cache_name=None) as fc:
        local_paths = []
        for i, filename in enumerate(EXPECTED_FILENAMES):
            full_path = f"{new_path}/test_file{i}.{filename.rsplit('.')[1]}"
            full_paths.append(full_path)
            local_path = fc.get_local_path(full_path)
            local_paths.append(local_path)
            _copy_file(EXPECTED_DIR / filename, local_path)
        ret = fc.upload(full_paths, anonymous=True)
        assert ret == local_paths
        assert fc.download_counter == 0
        assert fc.upload_counter == len(EXPECTED_FILENAMES)
    with FileCache(cache_name=None) as fc:
        local_paths = fc.retrieve(full_paths, anonymous=True)
        assert len(local_paths) == len(EXPECTED_FILENAMES)
        for local_path, filename in zip(local_paths, EXPECTED_FILENAMES):
            _compare_to_expected_path(local_path, filename)
        assert fc.download_counter == len(EXPECTED_FILENAMES)
        assert fc.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_complex_upl_multi_pfx_1(prefix):
    new_path = f'{prefix}/{uuid.uuid4()}'
    sub_paths = []
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(new_path, anonymous=True)
        local_paths = []
        for i, filename in enumerate(EXPECTED_FILENAMES):
            sub_path = f"test_file{i}.{filename.rsplit('.')[1]}"
            sub_paths.append(sub_path)
            local_path = pfx.get_local_path(sub_path)
            local_paths.append(local_path)
            _copy_file(EXPECTED_DIR / filename, local_path)
        ret = pfx.upload(sub_paths)
        assert ret == local_paths
        assert fc.download_counter == 0
        assert fc.upload_counter == len(EXPECTED_FILENAMES)
        assert pfx.download_counter == 0
        assert pfx.upload_counter == len(EXPECTED_FILENAMES)
    assert not fc.cache_dir.exists()
    with FileCache(cache_name=None) as fc:
        pfx = fc.new_path(new_path, anonymous=True)
        local_paths = pfx.retrieve(sub_paths)
        assert len(local_paths) == len(EXPECTED_FILENAMES)
        for local_path, filename in zip(local_paths, EXPECTED_FILENAMES):
            _compare_to_expected_path(local_path, filename)
        assert fc.download_counter == len(EXPECTED_FILENAMES)
        assert fc.upload_counter == 0
        assert fc.download_counter == len(EXPECTED_FILENAMES)
        assert fc.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        paths = [f'{new_path}/dir1/test_file{x}' for x in range(10)]
        local_paths = [fc.get_local_path(x) for x in paths]
        for lp in local_paths:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = fc.upload(paths)
        assert ret == local_paths
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths)
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_pfx_good(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        paths = [f'dir1/test_file{x}' for x in range(10)]
        local_paths = [pfx.get_local_path(x) for x in paths]
        for lp in local_paths:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = pfx.upload(paths)
        assert ret == local_paths
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths)
        assert pfx.download_counter == 0
        assert pfx.upload_counter == len(paths)
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_bad_1(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        paths = [f'{new_path}/dir1/test_file{x}' for x in range(10)]
        local_paths = [fc.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        with pytest.raises(FileNotFoundError):
            fc.upload(paths, anonymous=True)
        # However all of the other files should have been uploaded
        assert not fc.exists(paths[0], anonymous=True)
        for path in paths[1:]:
            assert fc.exists(path, anonymous=True)
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths) - 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_pfx_bad_1(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        paths = [f'dir1/test_file{x}' for x in range(10)]
        local_paths = [pfx.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        with pytest.raises(FileNotFoundError):
            pfx.upload(paths)
        # However all of the other files should have been uploaded
        assert not pfx.exists(paths[0])
        assert not (pfx / paths[0]).is_file()
        for path in paths[1:]:
            assert pfx.exists(path)
            assert (pfx / path).is_file()
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths) - 1
        assert pfx.download_counter == 0
        assert pfx.upload_counter == len(paths) - 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_bad_2(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        paths = [f'{new_path}/dir1/test_file{x}' for x in range(10)]
        local_paths = [fc.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = fc.upload(paths, anonymous=True, exception_on_fail=False)
        assert isinstance(ret[0], FileNotFoundError)
        for r, lp in zip(ret[1:], local_paths[1:]):
            assert isinstance(r, Path)
            assert r == lp
        assert not fc.exists(paths[0], anonymous=True)
        for path in paths[1:]:
            assert fc.exists(path, anonymous=True)
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths) - 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_pfx_bad_2(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        paths = [f'dir1/test_file{x}' for x in range(10)]
        local_paths = [pfx.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = pfx.upload(paths, exception_on_fail=False)
        assert isinstance(ret[0], FileNotFoundError)
        for r, lp in zip(ret[1:], local_paths[1:]):
            assert isinstance(r, Path)
            assert r == lp
        assert not pfx.exists(paths[0])
        for path in paths[1:]:
            assert pfx.exists(path)
        assert fc.download_counter == 0
        assert fc.upload_counter == len(paths) - 1
        assert pfx.download_counter == 0
        assert pfx.upload_counter == len(paths) - 1
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', BAD_WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_bad_3(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        paths = [f'{new_path}/dir1/test_file{x}' for x in range(10)]
        local_paths = [fc.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = fc.upload(paths, anonymous=True, exception_on_fail=False)
        assert isinstance(ret[0], FileNotFoundError)
        for r, lp in zip(ret[1:], local_paths[1:]):
            assert isinstance(r, Exception)
            assert not isinstance(r, FileNotFoundError)
        assert not fc.exists(paths[0], anonymous=True)
        for path in paths[1:]:
            assert fc.exists(path, anonymous=True)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
    assert not fc.cache_dir.exists()


@pytest.mark.parametrize('prefix', BAD_WRITABLE_CLOUD_PREFIXES)
def test_cloud_upl_multi_pfx_bad_3(prefix):
    with FileCache(cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        paths = [f'dir1/test_file{x}' for x in range(10)]
        local_paths = [pfx.get_local_path(x) for x in paths]
        for lp in local_paths[1:]:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = pfx.upload(paths, exception_on_fail=False)
        assert isinstance(ret[0], FileNotFoundError)
        for r, lp in zip(ret[1:], local_paths[1:]):
            assert isinstance(r, Exception)
            assert not isinstance(r, FileNotFoundError)
        assert not pfx.exists(paths[0])
        for path in paths[1:]:
            assert pfx.exists(path)
        assert fc.download_counter == 0
        assert fc.upload_counter == 0
        assert pfx.download_counter == 0
        assert pfx.upload_counter == 0
    assert not fc.cache_dir.exists()


def test_prefix_nthreads_bad():
    with FileCache(None) as fc:
        pfx = fc.new_path(HTTP_TEST_ROOT)
        with pytest.raises(ValueError):
            pfx.retrieve(EXPECTED_FILENAMES, nthreads=-1)
        with pytest.raises(ValueError):
            pfx.retrieve(EXPECTED_FILENAMES, nthreads=4.5)
        with pytest.raises(ValueError):
            pfx.exists(EXPECTED_FILENAMES, nthreads=-1)
        with pytest.raises(ValueError):
            pfx.exists(EXPECTED_FILENAMES, nthreads=4.5)


def test_url_bad():
    with FileCache(None) as fc:
        with pytest.raises(FileNotFoundError):
            fc.retrieve(f'{WINDOWS_PREFIX}/non-existent.txt')
        with pytest.raises(FileNotFoundError):
            fc.retrieve(f'file:///{WINDOWS_PREFIX}{WINDOWS_SLASH}non-existent.txt')
        assert not fc.exists(f'file://{WINDOWS_SLASH}' + str(EXPECTED_DIR) + '/' +
                             EXPECTED_FILENAMES[0] + '-bad')
        assert fc.exists(f'file://{WINDOWS_SLASH}' + str(EXPECTED_DIR) + '/' +
                         EXPECTED_FILENAMES[0])
        with pytest.raises(ValueError):
            fc.retrieve('file://xxx://yyy')
        with pytest.raises(ValueError):
            fc.retrieve('bad://bad-bucket/file.txt')
        with pytest.raises(ValueError):
            fc.retrieve('bad://non-existent.txt')


@pytest.mark.parametrize('prefix', INDEXABLE_PREFIXES)
def test_iterdir(prefix):
    wprefix = str(prefix).replace('\\', '/')
    with FileCache(anonymous=True) as fc:
        if prefix == HTTP_INDEXABLE_TEST_ROOT:
            objs = sorted(list(fc.iterdir(f'{prefix}')))
            assert objs == [f'{wprefix}/archsis.lbl',
                            f'{wprefix}/archsis.pdf',
                            f'{wprefix}/archsis.txt',
                            f'{wprefix}/docinfo.txt',
                            f'{wprefix}/edrsis.lbl',
                            f'{wprefix}/edrsis.pdf',
                            f'{wprefix}/edrsis.txt',
                            f'{wprefix}/report']
            objs = sorted(list(fc.iterdir(f'{prefix}/report')))
            assert objs == [f'{wprefix}/report/rptinfo.txt']
        else:
            objs = sorted(list(fc.iterdir(prefix)))
            assert objs == [f'{wprefix}/lorem1.txt', f'{wprefix}/subdir1']
            objs = sorted(list(fc.iterdir(f'{prefix}/subdir1')))
            assert objs == [f'{wprefix}/subdir1/lorem1.txt',
                            f'{wprefix}/subdir1/subdir2a',
                            f'{wprefix}/subdir1/subdir2b']


@pytest.mark.parametrize('prefix', INDEXABLE_PREFIXES)
def test_iterdir_metadata(prefix):
    wprefix = str(prefix).replace('\\', '/')
    with FileCache(anonymous=True) as fc:
        if prefix == HTTP_INDEXABLE_TEST_ROOT:
            objs = sorted(list(fc.iterdir_metadata(f'{prefix}')))
            assert len(objs) == 8
            assert objs[0][0] == f'{wprefix}/archsis.lbl'
            assert objs[0][1]['is_dir'] is False
            assert objs[0][1]['mtime'] == HTTP_ARCHSIS_LBL_MTIME
            assert objs[0][1]['size'] == 688
            assert objs[-1][1]['is_dir'] is True
            assert objs[-1][1]['mtime'] == HTTP_REPORT_DIR_MTIME
            assert objs[-1][1]['size'] is None
        else:
            objs = sorted(list(fc.iterdir_metadata(prefix)))
            assert len(objs) == 2
            assert objs[0][0] == f'{wprefix}/lorem1.txt'
            assert objs[0][1]['is_dir'] is False
            if prefix == GS_TEST_BUCKET_ROOT:
                assert objs[0][1]['mtime'] == GS_LORUM1_MTIME
                assert objs[0][1]['size'] == 24651
            elif prefix == S3_TEST_BUCKET_ROOT:
                assert objs[0][1]['mtime'] == S3_LORUM1_MTIME
                assert objs[0][1]['size'] == 24651
            else:
                assert objs[0][1]['mtime'] is not None
                assert objs[0][1]['size'] is not None
            assert objs[1][0] == f'{wprefix}/subdir1'
            assert objs[1][1]['is_dir'] is True
            objs = sorted(list(fc.iterdir_metadata(f'{prefix}/subdir1')))
            assert objs[0][0] == f'{wprefix}/subdir1/lorem1.txt'
            assert objs[0][1]['is_dir'] is False
            assert objs[0][1]['mtime'] is not None
            assert objs[0][1]['size'] is not None
            assert objs[1][0] == f'{wprefix}/subdir1/subdir2a'
            assert objs[1][1]['is_dir'] is True
            assert objs[2][0] == f'{wprefix}/subdir1/subdir2b'
            assert objs[2][1]['is_dir'] is True


@pytest.mark.parametrize('prefix', INDEXABLE_PREFIXES)
def test_iterdir_pfx(prefix):
    wprefix = str(prefix).replace('\\', '/')
    with FileCache(anonymous=True) as fc:
        if prefix == HTTP_INDEXABLE_TEST_ROOT:
            pfx1 = fc.new_path(f'{prefix}')
            objs = sorted([str(x) for x in pfx1.iterdir()])
            assert objs == [f'{wprefix}/archsis.lbl',
                            f'{wprefix}/archsis.pdf',
                            f'{wprefix}/archsis.txt',
                            f'{wprefix}/docinfo.txt',
                            f'{wprefix}/edrsis.lbl',
                            f'{wprefix}/edrsis.pdf',
                            f'{wprefix}/edrsis.txt',
                            f'{wprefix}/report']
        else:
            pfx1 = fc.new_path(prefix)
            objs = sorted([str(x) for x in pfx1.iterdir()])
            assert objs == [f'{wprefix}/lorem1.txt', f'{wprefix}/subdir1']
            pfx2 = fc.new_path(f'{prefix}/subdir1')
            objs = sorted([str(x) for x in pfx2.iterdir()])
            assert objs == [f'{wprefix}/subdir1/lorem1.txt',
                            f'{wprefix}/subdir1/subdir2a',
                            f'{wprefix}/subdir1/subdir2b']


@pytest.mark.parametrize('prefix', INDEXABLE_PREFIXES)
def test_iterdir_metadata_pfx(prefix):
    wprefix = str(prefix).replace('\\', '/')
    with FileCache(anonymous=True) as fc:
        if prefix == HTTP_INDEXABLE_TEST_ROOT:
            pfx1 = fc.new_path(f'{prefix}')
            objs = sorted([(str(x), y) for x, y in pfx1.iterdir_metadata()])
            assert len(objs) == 8
            assert objs[0][0] == f'{wprefix}/archsis.lbl'
            assert objs[0][1]['is_dir'] is False
            assert objs[0][1]['mtime'] == HTTP_ARCHSIS_LBL_MTIME
            assert objs[0][1]['size'] == 688
            assert objs[-1][1]['is_dir'] is True
            assert objs[-1][1]['mtime'] == HTTP_REPORT_DIR_MTIME
            assert objs[-1][1]['size'] is None
        else:
            pfx1 = fc.new_path(prefix)
            objs = sorted([(str(x), y) for x, y in pfx1.iterdir_metadata()])
            assert len(objs) == 2
            assert objs[0][0] == f'{wprefix}/lorem1.txt'
            assert objs[0][1]['is_dir'] is False
            assert objs[0][1]['mtime'] is not None
            assert objs[0][1]['size'] is not None
            assert objs[1][0] == f'{wprefix}/subdir1'
            assert objs[1][1]['is_dir'] is True
            pfx2 = fc.new_path(f'{prefix}/subdir1')
            objs = sorted([(str(x), y) for x, y in pfx2.iterdir_metadata()])
            assert len(objs) == 3
            assert objs[0][0] == f'{wprefix}/subdir1/lorem1.txt'
            assert objs[0][1]['is_dir'] is False
            assert objs[0][1]['mtime'] is not None
            assert objs[0][1]['size'] is not None
            assert objs[1][0] == f'{wprefix}/subdir1/subdir2a'
            assert objs[1][1]['is_dir'] is True
            assert objs[2][0] == f'{wprefix}/subdir1/subdir2b'
            assert objs[2][1]['is_dir'] is True


def test_local_unlink_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            path = temp_dir / 'test_file.txt'
            path.write_text('Hello')
            assert path.exists()
            assert fc.unlink(path) == str(path).replace('\\', '/')
            assert not path.exists()


def test_local_unlink_multi_good():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            path1 = temp_dir / 'test_file1.txt'
            path2 = temp_dir / 'test_file2.txt'
            path3 = temp_dir / 'test_file3.txt'
            path1.write_text('Hello')
            path2.write_text('Hello')
            path3.write_text('Hello')
            assert fc.unlink([path1, path2, path3]) == [str(path1), str(path2),
                                                        str(path3)]
            assert not path1.exists()
            assert not path2.exists()
            assert not path3.exists()


def test_local_unlink_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            path = temp_dir / 'test_file.txt'
            path2 = temp_dir / 'test_file2.txt'
            path.write_text('Hello')
            assert path.exists()
            assert not path2.exists()
            assert fc.unlink(path, exception_on_fail=False) == \
                str(path).replace('\\', '/')
            with pytest.raises(FileNotFoundError):
                assert fc.unlink(path2)
            assert isinstance(fc.unlink(path2, exception_on_fail=False), FileNotFoundError)


def test_local_unlink_multi_bad():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = Path(temp_dir).expanduser().resolve()
        with FileCache(cache_name=None) as fc:
            path1 = temp_dir / 'test_file1.txt'
            path2 = temp_dir / 'test_file2.txt'
            path3 = temp_dir / 'test_file3.txt'
            path1.write_text('Hello')
            path3.write_text('Hello')
            with pytest.raises(FileNotFoundError):
                fc.unlink([path1, path2, path3])
            assert not path1.exists()
            assert not path2.exists()
            assert not path3.exists()

            path1.write_text('Hello')
            path3.write_text('Hello')
            ret = fc.unlink([path1, path2, path3], exception_on_fail=False)
            assert ret[0] == str(path1)
            assert isinstance(ret[1], FileNotFoundError)
            assert ret[2] == str(path3)
            assert not path1.exists()
            assert not path2.exists()
            assert not path3.exists()


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_unlink(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        path = f'{new_path}/test_file.txt'
        local_path = fc.get_local_path(path)
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        assert local_path.exists()
        assert fc.exists(path)
        assert not fc.exists(path, bypass_cache=True)
        with pytest.raises(FileNotFoundError):
            fc.unlink(path, missing_ok=False)
        assert not local_path.exists()
        assert isinstance(fc.unlink(path, missing_ok=False, exception_on_fail=False),
                          FileNotFoundError)

        fc.unlink(path, missing_ok=True)
        assert not local_path.exists()
        assert not fc.exists(path)
        assert not fc.exists(path, bypass_cache=True)

        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        fc.upload(path)
        assert local_path.exists()
        assert fc.exists(path)
        assert fc.exists(path, bypass_cache=True)
        fc.unlink(path)
        assert not local_path.exists()
        assert not fc.exists(path)
        assert not fc.exists(path, bypass_cache=True)


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_unlink_multi(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        paths = [f'{new_path}/test_file{x}.txt' for x in range(5)]
        local_paths = [fc.get_local_path(x) for x in paths]
        for lp, p in zip(local_paths, paths):
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
            assert lp.exists()
            assert fc.exists(p)
            assert not fc.exists(p, bypass_cache=True)
        with pytest.raises(FileNotFoundError):
            fc.unlink(paths, missing_ok=False)
        for lp in local_paths:
            assert not lp.exists()

        for lp in local_paths:
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = fc.unlink(paths, exception_on_fail=False)
        for r in ret:
            assert isinstance(r, FileNotFoundError)
        for lp in local_paths:
            assert not lp.exists()

        for lp, p in zip(local_paths, paths):
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = fc.unlink(paths, missing_ok=True)
        assert ret == paths
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not fc.exists(p)
            assert not fc.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
        fc.upload(paths, exception_on_fail=False)
        with pytest.raises(FileNotFoundError):
            fc.unlink(paths, missing_ok=False)
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not fc.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
        fc.upload(paths, exception_on_fail=False)

        ret = fc.unlink(paths, exception_on_fail=False)
        for i, r in enumerate(ret):
            if i != 2:
                assert r == paths[i]
            else:
                assert isinstance(r, FileNotFoundError)
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not fc.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not fc.exists(p)
                assert not fc.exists(p, bypass_cache=True)
        fc.upload(paths, exception_on_fail=False)

        ret = fc.unlink(paths, missing_ok=True, exception_on_fail=False)
        for i, r in enumerate(ret):
            assert r == paths[i]
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not fc.exists(p, bypass_cache=True)


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_unlink_multi_pfx(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        pfx = fc.new_path(new_path, anonymous=True)
        paths = [f'test_file{x}.txt' for x in range(5)]
        local_paths = [pfx.get_local_path(x) for x in paths]
        for lp, p in zip(local_paths, paths):
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
            assert lp.exists()
            assert pfx.exists(p)
            assert not pfx.exists(p, bypass_cache=True)
        with pytest.raises(FileNotFoundError):
            pfx.unlink(paths, missing_ok=False)
        for lp in local_paths:
            assert not lp.exists()

        for lp, p in zip(local_paths, paths):
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = pfx.unlink(paths, exception_on_fail=False)
        for r in ret:
            assert isinstance(r, FileNotFoundError)
        for lp in local_paths:
            assert not lp.exists()

        for lp, p in zip(local_paths, paths):
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
        ret = pfx.unlink(paths, missing_ok=True)
        assert ret == [f'{new_path}/{x}' for x in paths]
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not pfx.exists(p)
            assert not pfx.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
        pfx.upload(paths, exception_on_fail=False)
        with pytest.raises(FileNotFoundError):
            pfx.unlink(paths, missing_ok=False)
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not pfx.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
        pfx.upload(paths, exception_on_fail=False)

        ret = pfx.unlink(paths, exception_on_fail=False)
        for i, r in enumerate(ret):
            if i != 2:
                assert r == f'{new_path}/{paths[i]}'
            else:
                assert isinstance(r, FileNotFoundError)
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not pfx.exists(p, bypass_cache=True)

        for i, (lp, p) in enumerate(zip(local_paths, paths)):
            if i != 2:
                _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], lp)
                assert lp.exists()
                assert pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
            else:
                assert not lp.exists()
                assert not pfx.exists(p)
                assert not pfx.exists(p, bypass_cache=True)
        pfx.upload(paths, exception_on_fail=False)

        ret = pfx.unlink(paths, missing_ok=True, exception_on_fail=False)
        for i, r in enumerate(ret):
            assert r == f'{new_path}/{paths[i]}'
        for lp in local_paths:
            assert not lp.exists()
        for p in paths:
            assert not pfx.exists(p, bypass_cache=True)


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_unlink_pfx(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = f'{prefix}/{uuid.uuid4()}'
        path = 'test_file.txt'
        pfx = fc.new_path(new_path, anonymous=True)
        local_path = pfx.get_local_path(path)
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        assert local_path.exists()
        assert pfx.exists(path)
        assert not pfx.exists(path, bypass_cache=True)
        with pytest.raises(FileNotFoundError):
            pfx.unlink(path)
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        pfx.unlink(path, missing_ok=True)
        assert not local_path.exists()
        assert not pfx.exists(path)
        assert not pfx.exists(path, bypass_cache=True)
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path)
        pfx.upload(path)
        assert local_path.exists()
        assert pfx.exists(path)
        assert pfx.exists(path, bypass_cache=True)
        pfx.unlink(path)
        assert not local_path.exists()
        assert not pfx.exists(path)
        assert not pfx.exists(path, bypass_cache=True)


def test_local_rename():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = FCPath(Path(temp_dir).expanduser().resolve())
        with FileCache(cache_name=None):
            path1 = temp_dir / 'test_file1.txt'
            path2 = temp_dir / 'test_file2.txt'
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], path1)
            assert path1.exists()
            assert not path2.exists()
            path1.rename(path2)
            assert not path1.exists()
            assert path2.exists()
            _compare_to_expected_path(path2, LIMITED_FILENAMES[0])

            with pytest.raises(FileNotFoundError):
                path1.rename(path2)


def test_local_replace():
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir = FCPath(Path(temp_dir).expanduser().resolve())
        with FileCache(cache_name=None):
            path1 = temp_dir / 'test_file1.txt'
            path2 = temp_dir / 'test_file2.txt'
            _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], path1)
            assert path1.exists()
            assert not path2.exists()
            path1.replace(path2)
            assert not path1.exists()
            assert path2.exists()
            _compare_to_expected_path(path2, LIMITED_FILENAMES[0])

            with pytest.raises(FileNotFoundError):
                path1.replace(path2)


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_rename_good(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = fc.new_path(f'{prefix}/{uuid.uuid4()}')
        path1 = new_path / 'test_file1.txt'
        path2 = new_path / 'test_file2.txt'
        local_path1 = path1.get_local_path()
        local_path2 = path2.get_local_path()
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path1)
        assert path1.exists()
        assert not path1.exists(bypass_cache=True)
        assert not path2.exists()
        path1.rename(path2)
        assert not local_path1.exists()
        assert local_path2.exists()
        path2.unlink()

    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = fc.new_path(f'{prefix}/{uuid.uuid4()}')
        path1 = new_path / 'test_file1.txt'
        path2 = new_path / 'test_file2.txt'
        local_path1 = path1.get_local_path()
        local_path2 = path2.get_local_path()
        _copy_file(EXPECTED_DIR / EXPECTED_FILENAMES[0], local_path1)
        path1.upload()
        assert path1.exists(bypass_cache=True)
        assert not path2.exists()
        path1.rename(path2)
        assert not local_path1.exists()
        assert not path1.exists()
        assert not path1.exists(bypass_cache=True)
        assert local_path2.exists()
        assert path2.exists()
        assert path2.exists(bypass_cache=True)
        _compare_to_expected_path(local_path2, LIMITED_FILENAMES[0])

        path2.get_local_path().unlink()
        path2.retrieve()
        _compare_to_expected_path(local_path2, LIMITED_FILENAMES[0])


@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_cloud_rename_bad(prefix):
    with FileCache(anonymous=True, cache_name=None) as fc:
        new_path = fc.new_path(f'{prefix}/{uuid.uuid4()}')
        path1 = new_path / 'test_file1.txt'
        path2 = new_path / 'test_file2.txt'
        with pytest.raises(FileNotFoundError):
            path1.rename(path2)
        assert not path1.exists()
        assert not path2.exists()


def test_rename_bad():
    gpath = FCPath(f'{GS_TEST_BUCKET_ROOT}/{uuid.uuid4()}')
    spath = FCPath(f'{S3_TEST_BUCKET_ROOT}/{uuid.uuid4()}')
    gpath1 = gpath / 'test_file1.txt'
    spath1 = spath / 'test_file1.txt'
    fpath1 = FCPath('/tmp/test_file1.txt')
    with pytest.raises(ValueError):
        gpath1.rename(spath1)
    with pytest.raises(ValueError):
        fpath1.rename(gpath1)


# THIS MUST BE AT THE END IN ORDER FOR CODE COVERAGE TO WORK
@pytest.mark.order(-1)
def test_atexit():
    fc = FileCache(cache_name=None)
    assert os.path.exists(fc.cache_dir)
    atexit._run_exitfuncs()
    assert not os.path.exists(fc.cache_dir)


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_all_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        mtime = fc.modification_time(f'{prefix}/lorem1.txt')
        if prefix == EXPECTED_DIR:
            # Local files should have modification times
            assert mtime is not None
            assert isinstance(mtime, float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtime == HTTP_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtime == GS_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtime == S3_LORUM1_MTIME
        else:
            assert False


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_all_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Test non-existent files
        with pytest.raises(FileNotFoundError):
            fc.modification_time(f'{prefix}/nonexistent.txt')


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_pfx_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        mtime = pfx.modification_time('lorem1.txt')
        if prefix == EXPECTED_DIR:
            # Local files should have modification times
            assert mtime is not None
            assert isinstance(mtime, float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtime == HTTP_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtime == GS_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtime == S3_LORUM1_MTIME
        else:
            assert False


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_pfx_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test non-existent files
        with pytest.raises(FileNotFoundError):
            pfx.modification_time('nonexistent.txt')


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Test multiple existing files
        filenames = [f'{prefix}/lorem1.txt', f'{prefix}/subdir1/lorem1.txt']
        mtimes = fc.modification_time(filenames)
        assert len(mtimes) == 2

        for idx, mtime in enumerate(mtimes):
            if prefix == EXPECTED_DIR:
                assert mtime is not None
                assert isinstance(mtime, float)
            elif prefix == HTTP_TEST_ROOT:
                assert mtime == (HTTP_LORUM1_MTIME if idx == 0 else HTTP_SUBDIR1_LORUM1_MTIME)
            elif prefix == GS_TEST_BUCKET_ROOT:
                assert mtime == (GS_LORUM1_MTIME if idx == 0 else GS_SUBDIR1_LORUM1_MTIME)
            elif prefix == S3_TEST_BUCKET_ROOT:
                assert mtime == (S3_LORUM1_MTIME if idx == 0 else S3_SUBDIR1_LORUM1_MTIME)
            else:
                assert False


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Test multiple non-existent files
        filenames = [f'{prefix}/nonexistent1.txt', f'{prefix}/nonexistent2.txt']
        with pytest.raises(FileNotFoundError):
            fc.modification_time(filenames)


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_mixed(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Test mix of existing and non-existing files
        filenames = [f'{prefix}/lorem1.txt', f'{prefix}/nonexistent.txt',
                     f'{prefix}/subdir1/lorem1.txt']

        # Should raise exception by default
        with pytest.raises(FileNotFoundError):
            fc.modification_time(filenames)

        # Should return exceptions when exception_on_fail=False
        mtimes = fc.modification_time(filenames, exception_on_fail=False)
        assert len(mtimes) == 3

        # First file should have valid modification time
        if prefix == EXPECTED_DIR:
            assert mtimes[0] is not None
            assert isinstance(mtimes[0], float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtimes[0] == HTTP_LORUM1_MTIME
            assert mtimes[2] == HTTP_SUBDIR1_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtimes[0] == GS_LORUM1_MTIME
            assert mtimes[2] == GS_SUBDIR1_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtimes[0] == S3_LORUM1_MTIME
            assert mtimes[2] == S3_SUBDIR1_LORUM1_MTIME

        # Second file should be FileNotFoundError
        assert isinstance(mtimes[1], FileNotFoundError)


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_pfx_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test multiple existing files
        filenames = ['lorem1.txt', 'subdir1/lorem1.txt']
        mtimes = pfx.modification_time(filenames)
        assert len(mtimes) == 2

        for idx, mtime in enumerate(mtimes):
            if prefix == EXPECTED_DIR:
                assert mtime is not None
                assert isinstance(mtime, float)
            elif prefix == HTTP_TEST_ROOT:
                assert mtime == (HTTP_LORUM1_MTIME if idx == 0 else HTTP_SUBDIR1_LORUM1_MTIME)
            elif prefix == GS_TEST_BUCKET_ROOT:
                assert mtime == (GS_LORUM1_MTIME if idx == 0 else GS_SUBDIR1_LORUM1_MTIME)
            elif prefix == S3_TEST_BUCKET_ROOT:
                assert mtime == (S3_LORUM1_MTIME if idx == 0 else S3_SUBDIR1_LORUM1_MTIME)
            else:
                assert False


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_pfx_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test multiple non-existent files
        filenames = ['nonexistent1.txt', 'nonexistent2.txt']
        with pytest.raises(FileNotFoundError):
            pfx.modification_time(filenames)


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_pfx_mixed(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test mix of existing and non-existing files
        filenames = ['lorem1.txt', 'nonexistent.txt', 'subdir1/lorem1.txt']

        # Should raise exception by default
        with pytest.raises(FileNotFoundError):
            pfx.modification_time(filenames)

        # Should return exceptions when exception_on_fail=False
        mtimes = pfx.modification_time(filenames, exception_on_fail=False)
        assert len(mtimes) == 3

        # First file should have valid modification time
        if prefix == EXPECTED_DIR:
            assert mtimes[0] is not None
            assert isinstance(mtimes[0], float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtimes[0] == HTTP_LORUM1_MTIME
            assert mtimes[2] == HTTP_SUBDIR1_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtimes[0] == GS_LORUM1_MTIME
            assert mtimes[2] == GS_SUBDIR1_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtimes[0] == S3_LORUM1_MTIME
            assert mtimes[2] == S3_SUBDIR1_LORUM1_MTIME

        # Second file should be FileNotFoundError
        assert isinstance(mtimes[1], FileNotFoundError)


@pytest.mark.parametrize('prefix', ALL_PREFIXES)
def test_modification_time_multi_pfx_mixed_2(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test mix of existing and non-existing files with different pattern
        filenames = ['nonexistent1.txt', 'lorem1.txt', 'nonexistent2.txt',
                     'subdir1/lorem1.txt']

        # Should raise exception by default
        with pytest.raises(FileNotFoundError):
            pfx.modification_time(filenames)

        # Should return exceptions when exception_on_fail=False
        mtimes = pfx.modification_time(filenames, exception_on_fail=False)
        assert len(mtimes) == 4

        # First file should be FileNotFoundError
        assert isinstance(mtimes[0], FileNotFoundError)

        # Second file should have valid modification time
        if prefix == EXPECTED_DIR:
            assert mtimes[1] is not None
            assert isinstance(mtimes[1], float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtimes[1] == HTTP_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtimes[1] == GS_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtimes[1] == S3_LORUM1_MTIME

        # Third file should be FileNotFoundError
        assert isinstance(mtimes[2], FileNotFoundError)

        # Fourth file should have valid modification time
        if prefix == EXPECTED_DIR:
            assert mtimes[3] is not None
            assert isinstance(mtimes[3], float)
        elif prefix == HTTP_TEST_ROOT:
            assert mtimes[3] == HTTP_SUBDIR1_LORUM1_MTIME
        elif prefix == GS_TEST_BUCKET_ROOT:
            assert mtimes[3] == GS_SUBDIR1_LORUM1_MTIME
        elif prefix == S3_TEST_BUCKET_ROOT:
            assert mtimes[3] == S3_SUBDIR1_LORUM1_MTIME


@pytest.mark.parametrize('prefix', GLOB_PREFIXES)
def test_is_dir_all_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        assert fc.is_dir(str(prefix))

        filecache.set_easy_logger()
        if prefix == HTTP_GLOB_TEST_ROOT:
            assert fc.is_dir(f'{prefix}/document')
            assert not fc.is_dir(f'{prefix}/document/archsis.lbl')
        else:
            assert fc.is_dir(f'{prefix}/subdir1')
            assert not fc.is_dir(f'{prefix}/lorem1.txt')


@pytest.mark.parametrize('prefix', GLOB_PREFIXES)
def test_is_dir_all_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        # Test non-existent path
        with pytest.raises(FileNotFoundError):
            fc.is_dir(f'{prefix}/nonexistent')


@pytest.mark.parametrize('prefix', GLOB_PREFIXES)
def test_is_dir_pfx_good(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        assert pfx.is_dir('')

        if prefix == HTTP_GLOB_TEST_ROOT:
            assert pfx.is_dir('document')
            assert not pfx.is_dir('document/archsis.lbl')
        else:
            assert pfx.is_dir('subdir1')
            assert not pfx.is_dir('lorem1.txt')


@pytest.mark.parametrize('prefix', GLOB_PREFIXES)
def test_is_dir_pfx_bad(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test non-existent path
        with pytest.raises(FileNotFoundError):
            pfx.is_dir('nonexistent')


@pytest.mark.parametrize('prefix', NON_HTTP_INDEXABLE_PREFIXES)
def test_is_dir_multi_pfx_mixed(prefix):
    with FileCache(cache_name=None, anonymous=True) as fc:
        pfx = fc.new_path(prefix)
        # Test mix of existing and non-existing paths
        paths = ['', 'nonexistent', 'subdir1']

        with pytest.raises(FileNotFoundError):
            pfx.is_dir('nonexistent')

        results = pfx.is_dir(paths, exception_on_fail=False)
        assert len(results) == 3
        assert results[0] is True
        assert isinstance(results[1], FileNotFoundError)
        assert results[2] is True


@pytest.mark.parametrize('time_sensitive', [False, True])
@pytest.mark.parametrize('cache_metadata', [False, True])
@pytest.mark.parametrize('prefix', WRITABLE_CLOUD_PREFIXES)
def test_modification_time_caching(time_sensitive, cache_metadata, prefix):
    unique_id = uuid.uuid4()
    with FileCache(cache_name=None, anonymous=True,
                   time_sensitive=time_sensitive,
                   cache_metadata=cache_metadata) as fc:
        pfx = fc.new_path(f'{prefix}/{unique_id}/file1.txt')
        with pfx.open('w') as fp:
            fp.write('hi')
        mtime_orig = pfx.modification_time()
        assert mtime_orig is not None
        assert isinstance(mtime_orig, float)
        lp = pfx.get_local_path()
        mtime_lp_orig = lp.stat().st_mtime
        if time_sensitive:
            # upload should update the remote file's mtime
            # the cache doesn't matter because the URL won't be in the cache now
            assert mtime_lp_orig == mtime_orig
        else:
            # upload should not update the remote file's mtime
            # the cache doesn't matter because the URL won't be in the cache now
            assert mtime_lp_orig != mtime_orig
        _ = pfx.modification_time()  # update the cache, if turned on

        time.sleep(1)  # Make sure mod times will be different

        with FileCache(cache_name=None, anonymous=True) as fc2:
            # fc doesn't have visibility into fc2, so we we upload a new version
            # there's no chance it will be cached
            pfx2 = fc2.new_path(f'{prefix}/{unique_id}/file1.txt')
            with pfx2.open('w') as fp:
                fp.write('bye')

        mtime_new = pfx.modification_time()
        if cache_metadata:
            assert mtime_new == mtime_orig  # Used cached version
        else:
            assert mtime_new != mtime_orig  # Remote changed

        mtime_new = pfx.modification_time(bypass_cache=True)
        assert mtime_new != mtime_orig  # Remote changed

        assert lp.stat().st_mtime == mtime_lp_orig  # Copy in this cache didn't change

        pfx.retrieve()  # Should do nothing if not time_sensitive

        if time_sensitive:
            # Copy in this cache was re-retrieved
            assert lp.read_text().strip() == 'bye'
            assert lp.stat().st_mtime == mtime_new
        else:
            # Copy in this cache was not re-retrieved
            assert lp.read_text().strip() == 'hi'
            assert lp.stat().st_mtime == mtime_lp_orig

        lp.unlink()
        pfx.retrieve()  # Force a download again

        if not prefix.startswith('s3:'):
            # This doesn't work on AWS for some reason
            # AssertionError: assert 1767731532.4137607 > 1767731533.0
            if time_sensitive:
                # Copy in this cache should have the new mtime
                assert lp.stat().st_mtime == mtime_new
            else:
                # Copy in this cache should have the time of the download
                # Depending on the local time vs. the time on the remote server,
                # this could be earlier or later.
                assert lp.stat().st_mtime != mtime_new


@pytest.mark.parametrize('time_sensitive', [False, True])
@pytest.mark.parametrize('cache_metadata', [False, True])
@pytest.mark.parametrize('mp_safe', [False, True])
def test_modification_time_caching_multi(time_sensitive, cache_metadata, mp_safe):
    filecache.set_easy_logger()
    prefix = f'{GS_WRITABLE_TEST_BUCKET_ROOT}/{uuid.uuid4()}'
    filenames = ['file1.txt', 'file2.txt', 'file3.txt']
    filenames2 = ['file1.txt', 'file2.txt', 'file4.txt']
    filecache.set_easy_logger()
    with FileCache(cache_name=None, anonymous=True,
                   time_sensitive=time_sensitive,
                   cache_metadata=cache_metadata,
                   mp_safe=mp_safe) as fc:
        pfx = fc.new_path(prefix)
        for filename in filenames:
            lp = pfx.get_local_path(filename)
            lp.write_text('hi')
        pfx.upload(filenames)

        mtime_orig = pfx.modification_time(filenames)
        assert mtime_orig[0] is not None
        assert isinstance(mtime_orig[0], float)
        assert mtime_orig[1] is not None
        assert isinstance(mtime_orig[1], float)
        assert mtime_orig[2] is not None
        assert isinstance(mtime_orig[2], float)

        lp = pfx.get_local_path(filenames)
        mtime_lp_orig = [x.stat().st_mtime for x in lp]
        if time_sensitive:
            assert all(a == b for a, b in zip(mtime_lp_orig, mtime_orig))
        else:
            # upload should not update the local file's mtime
            assert all(a != b for a, b in zip(mtime_lp_orig, mtime_orig))

        time.sleep(1)  # Make sure mod times will be different

        with FileCache(cache_name=None, anonymous=True,
                       time_sensitive=time_sensitive,
                       cache_metadata=cache_metadata,
                       mp_safe=mp_safe) as fc2:
            # fc doesn't have visibility into fc2, so we we upload a new version
            # there's no chance it will be cached
            pfx2 = fc2.new_path(prefix)
            # Only update the first two files
            for filename in filenames2:
                pfx2.get_local_path(filename).write_text('bye')
            pfx2.upload(filenames2)

        mtime_new = pfx.modification_time(filenames)
        if cache_metadata:
            # Used cached version
            assert all(a == b for a, b in zip(mtime_new, mtime_orig))
        else:
            # Remote changed for file1 and file2
            assert mtime_orig[0] != mtime_new[0]
            assert mtime_orig[1] != mtime_new[1]
            assert mtime_orig[2] == mtime_new[2]

        # Copy in this cache didn't change
        assert lp[0].stat().st_mtime == mtime_lp_orig[0]
        assert lp[1].stat().st_mtime == mtime_lp_orig[1]
        assert lp[2].stat().st_mtime == mtime_lp_orig[2]

        pfx.retrieve(filenames)  # Should do nothing if not time_sensitive

        if time_sensitive and not cache_metadata:
            # Copy in this cache was re-retrieved
            assert lp[0].read_text().strip() == 'bye'
            assert lp[1].read_text().strip() == 'bye'
            assert lp[2].read_text().strip() == 'hi'
            assert lp[0].stat().st_mtime == mtime_new[0]
            assert lp[1].stat().st_mtime == mtime_new[1]
            assert lp[2].stat().st_mtime == mtime_lp_orig[2]
        else:
            # Copy in this cache was not re-retrieved
            assert lp[0].read_text().strip() == 'hi'
            assert lp[1].read_text().strip() == 'hi'
            assert lp[2].read_text().strip() == 'hi'
            assert lp[0].stat().st_mtime == mtime_lp_orig[0]
            assert lp[1].stat().st_mtime == mtime_lp_orig[1]
            assert lp[2].stat().st_mtime == mtime_lp_orig[2]


@pytest.mark.parametrize('form', ('file:///', 'FILE:///', 'file://localhost/',
                                  'file://LocalHost/', 'file:/'))
def test_split_url_file_uri_forms(tmp_path, form):
    # RFC 8089: all of these name the same local path. Built from a native absolute
    # path, which on Windows starts with its drive.
    native = tmp_path.as_posix().lstrip('/')
    assert FileCache._split_url(f'{form}{native}') == ('file', '', str(tmp_path))


def test_split_url_file_uri_percent_escapes(tmp_path):
    path = tmp_path / 'a b'
    assert FileCache._split_url(path.as_uri()) == ('file', '', str(path))


@pytest.mark.parametrize('uri', ('file://host/share/x', 'file://host', 'file://host/',
                                 'file://'))
def test_split_url_file_uri_rejected(uri):
    # Another host's files aren't supported, and a URI must name an absolute path
    with pytest.raises(ValueError):
        FileCache._split_url(uri)


@pytest.mark.skipif(platform.system() == 'Windows',
                    reason='a drive letter is an absolute path on Windows')
def test_split_url_file_uri_drive_on_posix():
    # A Windows drive path is not absolute on POSIX
    with pytest.raises(ValueError):
        FileCache._split_url('file:///C:/x')


def test_get_local_path_file_uri(tmp_path):
    with FileCache(None) as fc:
        assert fc.get_local_path(tmp_path.as_uri()) == tmp_path
        assert fc.get_local_path(FCPath(tmp_path.as_uri())) == tmp_path


def test_filecache_repr_str():
    with FileCache(cache_name=None) as fc:
        r = repr(fc)
        assert r.startswith('FileCache(None,')
        assert 'anonymous=False' in r
        assert 'lock_timeout=60' in r
        assert 'nthreads=8' in r
        assert str(fc) == str(fc.cache_dir)

    # Named cache with non-default options
    with FileCache('repr-test', anonymous=True, lock_timeout=30, nthreads=4,
                   delete_on_exit=True) as fc:
        r = repr(fc)
        assert r.startswith("FileCache('repr-test',")
        assert 'anonymous=True' in r
        assert 'lock_timeout=30' in r
        assert 'nthreads=4' in r


@pytest.mark.parametrize('scheme', ('http', 'https', 'HTTPS'))
def test_http_host_case_shares_source_and_cache_dir(scheme):
    # Host names are case-insensitive (RFC 3986 section 3.2.2), so the same server
    # spelled with different case is one source with one cache directory
    with FileCache(None) as fc:
        lower = fc.get_local_path(f'{scheme}://pds-rings.seti.org/a/b.txt')
        mixed = fc.get_local_path(f'{scheme}://PDS-Rings.SETI.org/a/b.txt')
        assert lower == mixed
        assert lower.relative_to(fc.cache_dir).parts[0] == 'http_pds-rings.seti.org'
        source1, _, _ = fc._get_source_and_paths(
            f'{scheme}://pds-rings.seti.org/a/b.txt', None, None, None)
        source2, _, _ = fc._get_source_and_paths(
            f'{scheme}://PDS-Rings.SETI.org/a/b.txt', None, None, None)
        assert source1 is source2


def test_http_host_case_keeps_path_userinfo_and_port():
    # Only the host is case-insensitive: the path and any user information are not
    assert FileCache._split_url('https://User:PassWord@Example.COM:8080/Dir/File.TXT') == (
        'https', 'User:PassWord@example.com:8080', 'Dir/File.TXT')
    assert FileCache._split_url('http://Example.COM') == ('http', 'example.com', '')
    # A query or fragment with no path before it keeps its case
    assert FileCache._split_url('https://Example.COM?Token=AbC') == (
        'https', 'example.com?Token=AbC', '')
    assert FileCache._split_url('https://Example.COM#Part') == (
        'https', 'example.com#Part', '')
    assert FileCache._split_url('https://User@Example.COM:8080?Q=A#F') == (
        'https', 'User@example.com:8080?Q=A#F', '')
    # An IPv6 literal's hex digits are lowercased, but not its zone ID, which names a
    # case-sensitive network interface
    assert FileCache._split_url('http://[FE80::ABCD%25EthA]:8080/x') == (
        'http', '[fe80::abcd%25EthA]:8080', 'x')
    assert FileCache._split_url('http://[2001:DB8::1]/x') == ('http', '[2001:db8::1]', 'x')


def test_http_host_case_translators_see_the_normalized_host():
    seen = []

    def url_to_path(scheme, remote, path, cache_dir, cache_subdir):
        seen.append(remote)
        return None

    with FileCache(None, url_to_path=url_to_path) as fc:
        fc.get_local_path('https://Example.COM/a.txt')
    assert seen == ['example.com']


def test_cloud_bucket_case_is_kept():
    # Bucket names are not host names; some legacy S3 bucket names are mixed case
    assert FileCache._split_url('s3://My-Legacy-Bucket/a.txt') == (
        's3', 'My-Legacy-Bucket', 'a.txt')
    assert FileCache._split_url('gs://bucket/A.txt') == ('gs', 'bucket', 'A.txt')
