"""Sesiones breves en memoria para navegadores y WebViews, sin credenciales en las URL."""

import secrets
import time
from collections import deque
from dataclasses import dataclass

from aiogram.utils.web_app import safe_parse_webapp_init_data
from aiohttp import web

from bot.config import Config

SESSION_SECONDS = 12 * 60 * 60
PAIR_SECONDS = 90
ALPHABET = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"


@dataclass(frozen=True)
class Session:
    expires: float
    telegram: bool


class Access:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.local = cfg.web_host == "127.0.0.1" and not cfg.telegram_webapp_url
        self.open_local = self.local and not cfg.web_password
        self._sessions: dict[str, Session] = {}
        self._failures: deque[float] = deque()
        self._pairing: tuple[str, str, float] | None = None

    def check_origin(self, request: web.Request) -> None:
        if self.local and (
            request.url.host not in ("127.0.0.1", "localhost")
            or request.remote not in ("127.0.0.1", "::1")
            or "Forwarded" in request.headers
            or "X-Forwarded-For" in request.headers
        ):
            raise web.HTTPForbidden()
        expected = self.cfg.telegram_webapp_url or f"{'http' if self.local else 'https'}://{request.host}"
        if request.headers.get("Origin") != expected:
            raise web.HTTPForbidden()

    def valid(self, token: object) -> bool:
        session = self._sessions.get(token) if isinstance(token, str) else None
        return self.open_local or (session is not None and session.expires > time.monotonic())

    async def pair(self, request: web.Request) -> web.Response:
        """Solo una sesión verificada de Telegram puede autorizar otro navegador."""
        self.check_origin(request)
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        session = self._sessions.get(token)
        if scheme != "Bearer" or not session or not session.telegram or not self.valid(token):
            raise web.HTTPForbidden()
        code = "".join(secrets.choice(ALPHABET) for _ in range(12))
        self._pairing = code, token, time.monotonic() + PAIR_SECONDS
        return web.json_response({"code": code, "seconds": PAIR_SECONDS})

    def _redeem(self, value: object) -> bool:
        if not self._pairing or not isinstance(value, str) or not value.isascii():
            return False
        code, token, expires = self._pairing
        if expires <= time.monotonic() or not self.valid(token):
            self._pairing = None
            return False
        if not secrets.compare_digest(value.replace("-", "").replace(" ", "").upper(), code):
            return False
        self._pairing = None
        return True

    def _telegram(self, data: str) -> bool:
        if not self.cfg.telegram_webapp_url or not data:
            return False
        try:
            verified = safe_parse_webapp_init_data(token=self.cfg.telegram_token, init_data=data)
            age = time.time() - verified.auth_date.timestamp()
        except (ValueError, TypeError, OverflowError, OSError, RecursionError):
            return False
        return (
            -30 <= age <= 300
            and verified.user is not None
            and not verified.user.is_bot
            and verified.user.id == self.cfg.tg_admin_chat_id
            and verified.chat is None
            and verified.chat_type in (None, "private", "sender")
        )

    async def session(self, request: web.Request) -> web.Response:
        self.check_origin(request)
        if request.content_type != "application/json":
            raise web.HTTPUnsupportedMediaType()
        try:
            body = await request.json()
        except (ValueError, RecursionError):
            raise web.HTTPBadRequest() from None
        if not isinstance(body, dict):
            raise web.HTTPBadRequest()
        if request.method == "DELETE":
            if isinstance(body.get("token"), str):
                self._sessions.pop(body["token"], None)
            return web.Response(status=204)
        if self.open_local:
            return web.json_response({"token": ""})

        now = time.monotonic()
        while self._failures and self._failures[0] <= now - 60:
            self._failures.popleft()
        data = body.get("initData")
        telegram = isinstance(data, str) and self._telegram(data)
        authorized = telegram
        if not authorized and ("code" in body or "password" in body):
            if len(self._failures) >= 8:
                raise web.HTTPTooManyRequests(headers={"Retry-After": "60"})
            password = body.get("password")
            authorized = self._redeem(body.get("code")) or (
                bool(self.cfg.web_password)
                and isinstance(password, str)
                and secrets.compare_digest(password.encode(errors="surrogatepass"), self.cfg.web_password.encode())
            )
            if not authorized:
                self._failures.append(now)
        if not authorized:
            return web.json_response(
                {"password": bool(self.cfg.web_password), "telegram": bool(self.cfg.telegram_webapp_url)}, status=401
            )

        self._sessions = {key: session for key, session in self._sessions.items() if session.expires > now}
        if len(self._sessions) >= 32:
            self._sessions.pop(next(iter(self._sessions)))
        token = secrets.token_urlsafe(32)
        self._sessions[token] = Session(now + SESSION_SECONDS, telegram)
        return web.json_response({"token": token, "canPair": telegram})
