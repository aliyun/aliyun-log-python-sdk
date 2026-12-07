# -*- coding: utf-8 -*-
"""Unit tests for AuthV4 signing and URI encoding."""

from aliyun.log.auth import AuthV1, AuthV4
from aliyun.log.credentials import StaticCredentialsProvider
from aliyun.log.util import Util


def test_v4_uri_encode_ascii():
    assert AuthV4._v4_uri_encode('123abc!@#$%^&*()-=_+ ~|\\/') \
        == '123abc%21%40%23%24%25%5E%26%2A%28%29-%3D_%2B%20~%7C%5C%2F'


def test_v4_uri_encode_unicode():
    assert AuthV4._v4_uri_encode(u'!@#$%^&*()=-+ ~./_[()]%20你好\0đ❤\U0001f613') \
        == '%21%40%23%24%25%5E%26%2A%28%29%3D-%2B%20~.%2F_%5B%28%29%5D%2520%E4%BD%A0%E5%A5%BD%00%C4%91%E2%9D%A4%F0%9F%98%93'


def _make_auth(region='cn-hangzhou'):
    provider = StaticCredentialsProvider('acsddda21dsd', 'zxasdasdasw2')
    return AuthV4(provider, region)


def _common_headers():
    return {
        'hello': 'world',
        'hello-Text': 'a12X- ',
        ' Ko ': '',
        'x-log-test': 'het123',
        'x-acs-ppp': 'dds',
    }


def _common_url_params():
    return {
        ' abc': 'efg',
        ' agc ': '',
        '': 'efg',
        'A-bc': 'eFg',
    }


BODY = b'adasd= -asd zcas'


def test_sign_post_logstores():
    auth = _make_auth()
    sig = auth._do_sign_request('POST', '/logstores', _common_url_params(), _common_headers(), BODY, '20220808T032330Z')
    assert sig == ('SLS4-HMAC-SHA256 Credential=acsddda21dsd/20220808/cn-hangzhou/sls/aliyun_v4_request,'
                   'Signature=a98f5632e93836e63839cd836a54055f480020a9364ca944e2d34f2eb9bf1bed')


def test_sign_post_logstores_other_region():
    auth = _make_auth()
    auth._region = 'cn-shanghai'
    sig = auth._do_sign_request('POST', '/logstores', {}, {}, BODY, '20220808T032330Z')
    assert sig == ('SLS4-HMAC-SHA256 Credential=acsddda21dsd/20220808/cn-shanghai/sls/aliyun_v4_request,'
                   'Signature=8a10a5e723cb2e75964816de660b2c16a58af8bc0261f7f0722d832468c76ce8')


def test_sign_post_empty_body():
    auth = _make_auth()
    sig = auth._do_sign_request('POST', '/logstores', _common_url_params(), _common_headers(), '', '20220808T032330Z')
    assert sig == ('SLS4-HMAC-SHA256 Credential=acsddda21dsd/20220808/cn-hangzhou/sls/aliyun_v4_request,'
                   'Signature=5a66d8f8051983e0e9d08e0f960ef9252ef971eead5bb5c7acec8617a2eb2701')


def test_sign_get_empty_body():
    auth = _make_auth()
    sig = auth._do_sign_request('GET', '/logstores', _common_url_params(), _common_headers(), '', '20220808T032330Z')
    assert sig == ('SLS4-HMAC-SHA256 Credential=acsddda21dsd/20220808/cn-hangzhou/sls/aliyun_v4_request,'
                   'Signature=d92741852500791d662a8d469ff61627c0559ecd86c3f59b7bf6772b6c62666a')


def test_sign_post_with_extra_params():
    auth = _make_auth()
    params = _common_url_params()
    params['abs-ij*asd/vc'] = 'a~js+d ada'
    params['a abAas123/vc'] = 'a~jdad a2ADFs+d ada'
    sig = auth._do_sign_request('POST', '/logstores/hello/a+*~bb/cc', params, _common_headers(), BODY, '20220808T032330Z')
    assert sig == ('SLS4-HMAC-SHA256 Credential=acsddda21dsd/20220808/cn-hangzhou/sls/aliyun_v4_request,'
                   'Signature=2c204068e961a8813a6bcf7ac422f7fa6e9bf9a5da493e0165dfe100854d18ff')


def test_util_hmac_sha256():
    expected = 'hNNf3Nv33R//Gxu++a0anEi7d5xbS5gapaPd/6eIxTk='
    msg = ('GET\n\n\nMon, 3 Jan 2010 08:33:47 GMT\n'
           'x-log-apiversion:0.6.0\nx-log-bodyrawsize:0\nx-log-signaturemethod:hmac-sha256\n/logstores')
    assert Util.hmac_sha256(msg, 'mockAccessKeySecret') == expected
    assert Util.hmac_sha256(msg.encode('utf-8'), b'mockAccessKeySecret') == expected


def test_auth_v1_get_sha256(monkeypatch):
    monkeypatch.setattr(AuthV1, '_getGMT', staticmethod(lambda: 'Mon, 3 Jan 2010 08:33:47 GMT'))
    auth = AuthV1(StaticCredentialsProvider('mockAccessKeyID', 'mockAccessKeySecret'))
    headers = {
        'x-log-apiversion': '0.6.0',
        'x-log-bodyrawsize': '0',
    }
    auth.sign_request('GET', '/logstores', {}, headers, None)
    assert headers['x-log-signaturemethod'] == 'hmac-sha256'
    assert headers['Authorization'] == 'LOG mockAccessKeyID:hNNf3Nv33R//Gxu++a0anEi7d5xbS5gapaPd/6eIxTk='


def test_auth_v1_post_with_body_params_and_sts_sha256(monkeypatch):
    import base64
    import hashlib
    import hmac

    monkeypatch.setattr(AuthV1, '_getGMT', staticmethod(lambda: 'Mon, 3 Jan 2010 08:33:47 GMT'))
    auth = AuthV1(StaticCredentialsProvider('test-ak', 'test-sk', 'test-sts-token'))
    body = b'{"key":"value"}'
    headers = {
        'Content-Type': 'application/json',
        'x-log-apiversion': '0.6.0',
        'x-log-bodyrawsize': str(len(body)),
    }
    params = {'type': 'log', 'offset': '0'}
    auth.sign_request('POST', '/logstores/demo/logs', params, headers, body)
    assert headers['x-log-signaturemethod'] == 'hmac-sha256'
    assert headers['x-acs-security-token'] == 'test-sts-token'
    expected_md5 = hashlib.md5(body).hexdigest().upper()
    sign_str = (
        'POST\n{md5}\napplication/json\nMon, 3 Jan 2010 08:33:47 GMT\n'
        'x-acs-security-token:test-sts-token\n'
        'x-log-apiversion:0.6.0\n'
        'x-log-bodyrawsize:{size}\n'
        'x-log-signaturemethod:hmac-sha256\n'
        '/logstores/demo/logs?offset=0&type=log'
    ).format(md5=expected_md5, size=len(body))
    expected_sig = base64.b64encode(hmac.new(b'test-sk', sign_str.encode('utf-8'), hashlib.sha256).digest()).decode('utf-8')
    assert headers['Authorization'] == 'LOG test-ak:' + expected_sig
