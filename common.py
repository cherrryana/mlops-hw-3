import os
import json
import secrets
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from fastapi import Header, HTTPException

users = json.loads(Path("data/service_state.json").read_text())["identities"]


def db():
    return psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row,
                           autocommit=True, connect_timeout=3, options="-c statement_timeout=5000")


def headers(user_id, space="main"):
    h = {"Authorization": "Bearer " + os.environ["TOKEN_" + user_id.upper()]}
    if space != "main":
        h.update({"X-Space": space, "X-Test": os.environ["TEST_KEY"]})
    return h


def get_user(authorization: str = Header(""), x_space: str = Header("main", max_length=80),
             x_test: str = Header("")):
    if not authorization.isascii() or not x_test.isascii():
        raise HTTPException(401, "Неверный заголовок")
    if x_space != "main" and not secrets.compare_digest(x_test, os.environ["TEST_KEY"]):
        raise HTTPException(403, "Неверный ключ для теста")
    for user in users:
        if secrets.compare_digest(headers(user["user_id"])["Authorization"], authorization):
            return dict(user, space=x_space)
    raise HTTPException(401, "Неверный токен")
