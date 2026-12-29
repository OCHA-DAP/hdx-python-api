"""User Tests"""

import copy
import json
from pathlib import Path
from typing import Any, ClassVar

import pytest
from hdx.utilities.dictandlist import merge_two_dictionaries
from hdx.utilities.loader import load_yaml

from .. import MockResponse, user_data
from hdx.api.configuration import Configuration
from hdx.data.hdxobject import HDXError
from hdx.data.user import User

resultdict = {
    "openid": None,
    "about": "Data Scientist",
    "apikey": "31e86726-2993-4d82-be93-3d2133c81d94",
    "display_name": "xxx",
    "name": "MyUser1",
    "created": "2017-03-22T09:55:55.871573",
    "email_hash": "9e2fc15d8cc65f43136f9dcef05fa184",
    "email": "xxx@gmail.com",
    "sysadmin": False,
    "activity_streams_email_notifications": False,
    "state": "active",
    "number_of_edits": 0,
    "fullname": "xxx xxx",
    "id": "9f3e9973-7dbe-4c65-8820-f48578e3ffea",
    "number_created_packages": 0,
}
orgdict = load_yaml(
    Path("tests") / "fixtures" / "organization" / "organization_show_results.yaml"
)
orgdict2 = copy.deepcopy(orgdict)
del orgdict2["users"]
del orgdict2["packages"]
del orgdict2["extras"]
orglist = [orgdict2]

result2dict = copy.deepcopy(resultdict)
result2dict["email"] = "aaa@gmail.com"
user_list = [resultdict, result2dict]

user_autocomplete = [
    {
        "fullname": "Fake Test",
        "id": "2ea425bf-130d-4b63-b755-5cc5435b4b75",
        "name": "another-fake-tester",
    }
]


user_tokenlist = [
    {
        "id": "123",
        "name": "my_token",
        "user_id": "9f3e9973-7dbe-4c65-8820-f48578e3ffea",
    }
]


def user_mockshow(url, datadict):
    if "show" not in url:
        return MockResponse(
            404,
            '{"success": false, "error": {"message": "TEST ERROR: Not show", "__type": "TEST ERROR: Not Show Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
        )
    result = json.dumps(resultdict)
    if (
        datadict["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        or datadict["id"] == "MyUser1"
    ):
        return MockResponse(
            200,
            f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}}',
        )
    if datadict["id"] == "TEST2":
        return MockResponse(
            404,
            '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
        )
    if datadict["id"] == "TEST3":
        return MockResponse(
            200,
            '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
        )
    return MockResponse(
        404,
        '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
    )


def mocklist(url):
    if "list" not in url:
        return MockResponse(
            404,
            '{"success": false, "error": {"message": "TEST ERROR: Not all", "__type": "TEST ERROR: Not All Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_list"}',
        )
    return MockResponse(
        200,
        f'{{"success": true, "result": {json.dumps(user_list)}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_list"}}',
    )


class TestUser:
    token_valid = True
    smtp_initargs: ClassVar[dict[str, Any]] = {
        "host": "localhost",
        "port": 123,
        "local_hostname": "mycomputer.fqdn.com",
        "timeout": 3,
        "source_address": ("machine", 456),
    }
    username = "user@user.com"
    password = "pass"
    email_config_dict: ClassVar[dict[str, Any]] = {
        "connection_type": "ssl",
        "username": username,
        "password": password,
    }
    subject = "hello"
    text_body = "hello there"
    html_body = """\
<html>
  <head></head>
  <body>
    <p>Hi!<br>
    </p>
  </body>
</html>
"""
    sender = "me@gmail.com"
    mail_options: ClassVar[list[str]] = ["a", "b"]
    rcpt_options: ClassVar[list[int]] = [1, 2]
    email_config_dict.update(smtp_initargs)

    @pytest.fixture(scope="class")
    @classmethod
    def static_yaml(cls, configfolder):
        return configfolder / "hdx_user_static.yaml"

    @pytest.fixture(scope="class")
    @classmethod
    def static_json(cls, configfolder):
        return configfolder / "hdx_user_static.json"

    @pytest.fixture(scope="function")
    def read(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                datadict = json.loads(data.decode("utf-8"))
                return user_mockshow(url, datadict)

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_create(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                datadict = json.loads(data.decode("utf-8"))
                if "show" in url:
                    return user_mockshow(url, datadict)
                if "create" not in url:
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "TEST ERROR: Not create", "__type": "TEST ERROR: Not Create Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_create"}',
                    )

                resultdictcopy = copy.deepcopy(resultdict)
                resultdictcopy["state"] = datadict["state"]
                result = json.dumps(resultdictcopy)
                if datadict["name"] == "MyUser1":
                    return MockResponse(
                        200,
                        f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_create"}}',
                    )
                if datadict["name"] == "MyUser2":
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_create"}',
                    )
                if datadict["name"] == "MyUser3":
                    return MockResponse(
                        200,
                        '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_create"}',
                    )

                return MockResponse(
                    404,
                    '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_create"}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_update(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                datadict = json.loads(data.decode("utf-8"))
                if "show" in url:
                    return user_mockshow(url, datadict)
                if "update" not in url:
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "TEST ERROR: Not update", "__type": "TEST ERROR: Not Update Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_update"}',
                    )
                resultdictcopy = copy.deepcopy(resultdict)
                merge_two_dictionaries(resultdictcopy, datadict)

                result = json.dumps(resultdictcopy)
                if datadict["name"] == "MyUser1":
                    return MockResponse(
                        200,
                        f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_update"}}',
                    )
                if datadict["name"] == "MyUser2":
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_update"}',
                    )
                if datadict["name"] == "MyUser3":
                    return MockResponse(
                        200,
                        '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_update"}',
                    )

                return MockResponse(
                    404,
                    '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_update"}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_delete(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "show" in url:
                    return user_mockshow(url, datadict)
                if "delete" not in url:
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "TEST ERROR: Not delete", "__type": "TEST ERROR: Not Delete Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_delete"}',
                    )
                if datadict["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea":
                    return MockResponse(
                        200,
                        f'{{"success": true, "result": {decodedata}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_delete"}}',
                    )

                return MockResponse(
                    404,
                    '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_delete"}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def show_current_user(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                if "show" not in url:
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "TEST ERROR: Not show", "__type": "TEST ERROR: Not Show Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
                    )
                result = json.dumps(resultdict)
                return MockResponse(
                    200,
                    f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_list(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                json.loads(data.decode("utf-8"))
                return mocklist(url)

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_listorgs(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "user" in url:
                    if "show" in url:
                        return user_mockshow(url, datadict)
                    elif "list" in url:
                        return MockResponse(
                            200,
                            f'{{"success": true, "result": {json.dumps(orglist)}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=organization_list"}}',
                        )
                elif "organization" in url and "show" in url:
                    result = json.dumps(orgdict)
                    if (
                        datadict["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
                        or datadict["id"] == "TEST1"
                    ):
                        return MockResponse(
                            200,
                            f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}}',
                        )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_check_current_user_write_access(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "user" in url:
                    if "show" in url:
                        configuration = Configuration.read()
                        hdx_key = configuration.hdx_key
                        if hdx_key == "fail":
                            return MockResponse(
                                404,
                                '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}',
                            )
                        result = json.dumps(resultdict)
                        return MockResponse(
                            200,
                            f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}}',
                        )
                    elif "list" in url:
                        return MockResponse(
                            200,
                            f'{{"success": true, "result": {json.dumps(orglist)}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=organization_list"}}',
                        )
                elif "organization" in url and "show" in url:
                    result = json.dumps(orgdict)
                    if (
                        datadict["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
                        or datadict["id"] == "TEST1"
                    ):
                        return MockResponse(
                            200,
                            f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_show"}}',
                        )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_listorgs_invalid(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "user" in url:
                    if "show" in url:
                        return user_mockshow(url, datadict)
                    elif "list" in url:
                        return MockResponse(
                            404,
                            '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=organization_list"}',
                        )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_tokenlist(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "user" in url:
                    return user_mockshow(url, datadict)
                elif "token" in url and datadict["user_id"] == "MyUser1":
                    result = json.dumps(user_tokenlist)
                    return MockResponse(
                        200,
                        f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_tokenlist"}}',
                    )
                return MockResponse(
                    404,
                    '{"success": false, "error": {"message": "Not found", "__type": "Not Found Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_tokenlist"}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_tokeninfo(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                if "hdx_token_info" in url and TestUser.token_valid:
                    return MockResponse(
                        200,
                        '{"success": true, "result": {"email_hash": "9e2fc15d8cc65f43136f9dcef05fa184", "token_name": "my_token"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=hdx_token_info"}',
                    )
                return MockResponse(
                    409,
                    '{"success": false, "error": {"message": "Invalid token", "__type": "Validation Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=hdx_token_info"}',
                )

        Configuration.read().remoteckan().session = MockSession()

    @pytest.fixture(scope="function")
    def post_autocomplete(self):
        class MockSession:
            @staticmethod
            def post(url, data, **kwargs):
                decodedata = data.decode("utf-8")
                datadict = json.loads(decodedata)
                if "autocomplete" not in url or "fake" not in datadict["q"]:
                    return MockResponse(
                        404,
                        '{"success": false, "error": {"message": "TEST ERROR: Not autocomplete", "__type": "TEST ERROR: Not Autocomplete Error"}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_autocomplete"}',
                    )
                result = json.dumps(user_autocomplete)
                return MockResponse(
                    200,
                    f'{{"success": true, "result": {result}, "help": "http://test-data.humdata.org/api/3/action/help_show?name=user_autocomplete"}}',
                )

        Configuration.read().remoteckan().session = MockSession()

    def test_read_from_hdx(self, configuration, read, mocksmtp):
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        assert user["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        assert user["name"] == "MyUser1"
        user = User.read_from_hdx("TEST2")
        assert user is None
        user = User.read_from_hdx("TEST3")
        assert user is None
        config = Configuration.read()
        config.setup_emailer(email_config_dict=TestUser.email_config_dict)
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        user.email(
            TestUser.subject,
            TestUser.text_body,
            html_body=TestUser.html_body,
            sender=TestUser.sender,
            mail_options=TestUser.mail_options,
            rcpt_options=TestUser.rcpt_options,
        )
        email = config.emailer()
        assert email.server.type == "smtpssl"
        assert email.server.initargs == TestUser.smtp_initargs
        assert email.server.username == TestUser.username
        assert email.server.password == TestUser.password
        assert email.server.sender == TestUser.sender
        assert email.server.recipients == ["xxx@gmail.com"]
        assert "Content-Type: multipart/alternative;" in email.server.msg
        assert (
            """\
MIME-Version: 1.0
Subject: hello
From: me@gmail.com
To: xxx@gmail.com"""
            in email.server.msg
        )
        assert (
            """\
Content-Type: text/plain; charset="us-ascii"
MIME-Version: 1.0
Content-Transfer-Encoding: 7bit

hello there"""
            in email.server.msg
        )
        assert (
            """\
Content-Type: text/html; charset="us-ascii"
MIME-Version: 1.0
Content-Transfer-Encoding: 7bit

<html>
  <head></head>
  <body>
    <p>Hi!<br>
    </p>
  </body>
</html>"""
            in email.server.msg
        )
        assert email.server.send_args == {
            "mail_options": ["a", "b"],
            "rcpt_options": [1, 2],
        }

    def test_create_in_hdx(self, configuration, post_create):
        user = User()
        with pytest.raises(HDXError):
            user.create_in_hdx()
        user["id"] = "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        user["name"] = "LALA"
        with pytest.raises(HDXError):
            user.create_in_hdx()

        data = copy.deepcopy(user_data)
        user = User(data)
        user.create_in_hdx()
        assert user["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        assert user["capacity"] == "admin"
        assert user["state"] == "active"

        data["name"] = "MyUser2"
        user = User(data)
        with pytest.raises(HDXError):
            user.create_in_hdx()

        data["name"] = "MyUser3"
        user = User(data)
        with pytest.raises(HDXError):
            user.create_in_hdx()

    def test_update_in_hdx(self, configuration, post_update):
        user = User()
        user["id"] = "NOTEXIST"
        with pytest.raises(HDXError):
            user.update_in_hdx()
        user["name"] = "LALA"
        with pytest.raises(HDXError):
            user.update_in_hdx()

        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        assert user["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        assert user["about"] == "Data Scientist"

        user["about"] = "IMO"
        user["id"] = "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        user["name"] = "MyUser1"
        user["capacity"] = "member"
        user.update_in_hdx()
        assert user["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        assert user["about"] == "IMO"
        assert user["capacity"] == "member"
        assert user["state"] == "active"

        user["id"] = "NOTEXIST"
        with pytest.raises(HDXError):
            user.update_in_hdx()

        del user["id"]
        with pytest.raises(HDXError):
            user.update_in_hdx()

        data = copy.deepcopy(user_data)
        data["name"] = "MyUser1"
        data["id"] = "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        user = User(data)
        user.create_in_hdx()
        assert user["id"] == "9f3e9973-7dbe-4c65-8820-f48578e3ffea"
        assert user["about"] == "Data Scientist"
        assert user["state"] == "active"

    def test_delete_from_hdx(self, configuration, post_delete):
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        user.delete_from_hdx()
        del user["id"]
        with pytest.raises(HDXError):
            user.delete_from_hdx()

    def test_update_yaml(self, configuration, static_yaml):
        data = copy.deepcopy(user_data)
        user = User(data)
        assert user["name"] == "MyUser1"
        assert user["about"] == "Data Scientist"
        user.update_from_yaml(static_yaml)
        assert user["name"] == "MyUser1"
        assert user["about"] == "IMO"

    def test_update_json(self, configuration, static_json):
        data = copy.deepcopy(user_data)
        user = User(data)
        assert user["name"] == "MyUser1"
        assert user["about"] == "Data Scientist"
        user.update_from_json(static_json)
        assert user["name"] == "MyUser1"
        assert user["about"] == "other"

    def test_get_current_user(self, configuration, show_current_user):
        user = User.get_current_user()
        assert user["name"] == "MyUser1"

    def test_get_all_users(self, configuration, post_list, mocksmtp):
        users = User.get_all_users()
        assert len(users) == 2
        config = Configuration.read()
        config.setup_emailer(email_config_dict=TestUser.email_config_dict)
        User.email_users(
            users,
            TestUser.subject,
            TestUser.text_body,
            html_body=TestUser.html_body,
            sender=TestUser.sender,
            cc=users,
            bcc=users,
            mail_options=TestUser.mail_options,
            rcpt_options=TestUser.rcpt_options,
        )
        email = config.emailer()
        assert email.server.type == "smtpssl"
        assert email.server.initargs == TestUser.smtp_initargs
        assert email.server.username == TestUser.username
        assert email.server.password == TestUser.password
        assert email.server.sender == TestUser.sender
        assert email.server.recipients == [
            "xxx@gmail.com",
            "aaa@gmail.com",
            "xxx@gmail.com",
            "aaa@gmail.com",
            "xxx@gmail.com",
            "aaa@gmail.com",
        ]
        assert "Content-Type: multipart/alternative;" in email.server.msg
        assert (
            """\
MIME-Version: 1.0
Subject: hello
From: me@gmail.com
To: xxx@gmail.com, aaa@gmail.com
Cc: xxx@gmail.com, aaa@gmail.com"""
            in email.server.msg
        )
        assert (
            """\
Content-Type: text/plain; charset="us-ascii"
MIME-Version: 1.0
Content-Transfer-Encoding: 7bit

hello there"""
            in email.server.msg
        )
        assert (
            """\
Content-Type: text/html; charset="us-ascii"
MIME-Version: 1.0
Content-Transfer-Encoding: 7bit

<html>
  <head></head>
  <body>
    <p>Hi!<br>
    </p>
  </body>
</html>"""
            in email.server.msg
        )
        assert email.server.send_args == {
            "mail_options": ["a", "b"],
            "rcpt_options": [1, 2],
        }
        User.email_users(
            users,
            TestUser.subject,
            TestUser.text_body,
            sender=TestUser.sender,
        )
        assert email.server.recipients == ["xxx@gmail.com", "aaa@gmail.com"]
        with pytest.raises(ValueError):
            User.email_users(
                [],
                TestUser.subject,
                TestUser.text_body,
                sender=TestUser.sender,
                mail_options=TestUser.mail_options,
                rcpt_options=TestUser.rcpt_options,
            )

    def test_get_organizations(self, configuration, post_listorgs):
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        organizations = user.get_organization_dicts()
        assert organizations[0]["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
        assert len(organizations) == 1
        organizations = user.get_organizations()
        assert organizations[0]["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
        assert len(organizations) == 1
        result = user.check_organization_access("b67e6c74-c185-4f43-b561-0e114a736f19")
        assert result is True
        result = user.check_organization_access("acled")
        assert result is True
        result = user.check_organization_access("lala")
        assert result is False

        organizations = User.get_current_user_organization_dicts()
        assert organizations[0]["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
        assert len(organizations) == 1
        organizations = User.get_current_user_organizations()
        assert organizations[0]["id"] == "b67e6c74-c185-4f43-b561-0e114a736f19"
        assert len(organizations) == 1
        result = User.check_current_user_organization_access(
            "b67e6c74-c185-4f43-b561-0e114a736f19"
        )
        assert result is True
        result = User.check_current_user_organization_access("acled")
        assert result is True
        result = User.check_current_user_organization_access("lala")
        assert result is False

    def test_get_organizations_invalid_user(self, configuration, post_listorgs_invalid):
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        user["name"] = "lala"
        assert user.get_organization_dicts() == []
        assert User.get_current_user_organization_dicts() == []

    def test_check_current_user_write_access(
        self, configuration, post_check_current_user_write_access
    ):
        username = User.check_current_user_write_access(
            "b67e6c74-c185-4f43-b561-0e114a736f19"
        )
        assert username == "MyUser1"
        username = User.check_current_user_write_access("acled")
        assert username == "MyUser1"
        with pytest.raises(PermissionError):
            User.check_current_user_write_access("lala")
        with pytest.raises(PermissionError):
            configuration = Configuration.read()
            hdx_key = configuration.hdx_key
            configuration.hdx_key = "fail"
            User.check_current_user_write_access("b67e6c74-c185-4f43-b561-0e114a736f19")
            configuration.hdx_key = hdx_key
        with pytest.raises(PermissionError):
            configuration = Configuration.read()
            hdx_key = configuration.hdx_key
            configuration.hdx_key = None
            User.check_current_user_write_access("acled", configuration=configuration)
            configuration.hdx_key = hdx_key

    def test_get_token_list(self, configuration, post_tokenlist):
        user = User.read_from_hdx("9f3e9973-7dbe-4c65-8820-f48578e3ffea")
        tokens = user.get_token_list()
        assert tokens == [
            {
                "id": "123",
                "name": "my_token",
                "user_id": "9f3e9973-7dbe-4c65-8820-f48578e3ffea",
            }
        ]
        user["name"] = "lala"
        assert user.get_token_list() == []

    def test_get_current_token_info(self, configuration, post_tokeninfo):
        assert User.get_current_token_info() == {
            "email_hash": "9e2fc15d8cc65f43136f9dcef05fa184",
            "token_name": "my_token",
        }
        TestUser.token_valid = False
        with pytest.raises(HDXError):
            User.get_current_token_info()
        TestUser.token_valid = True

    def test_autocomplete(self, configuration, post_autocomplete):
        assert User.autocomplete("fake%20test") == user_autocomplete
