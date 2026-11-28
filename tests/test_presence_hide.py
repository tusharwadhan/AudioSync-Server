"""Hiding my online dot / last seen / typing from ONE friend (PRESENCE_HIDE).

Covers everything that can be checked without Postgres: who a presence
broadcast reaches, the "who is online" list a viewer is given, the typing
indicator, failing closed when the hide list cannot be read, the setter's
behaviour with the flag on and off, and unfriend dropping hide rows. The
database is replaced by a tiny fake that records the statements it is given.
The friends-list flag (`_friend_summaries`) needs a real database and is
exercised on the server.
"""
import asyncio
import json
import sys

sys.path.insert(0, 'd:/projects/audiosync-yt-dlp/server')
import social


class FakeWS:
    def __init__(self):
        self.sent = []

    async def send_text(self, payload):
        self.sent.append(json.loads(payload))


def types(ws):
    return [m.get("type") for m in ws.sent]


class FakeResult:
    def __init__(self, rows, one):
        self._rows, self._one = rows, one

    def scalars(self):
        return self

    def all(self):
        return list(self._rows)

    def scalar_one_or_none(self):
        return self._one


class FakeScope:
    """Stands in for social._session_scope: records every statement."""
    log = []
    rows = []          # what "select ... hidden viewers" returns
    friend = True      # whether the friend check finds a Friendship row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def execute(self, stmt):
        FakeScope.log.append(str(stmt))
        return FakeResult(FakeScope.rows, 1 if FakeScope.friend else None)

    async def commit(self):
        pass

    async def close(self):
        pass


async def run():
    ok = True

    def check(label, cond):
        nonlocal ok
        ok &= bool(cond)
        print(f"  {'ok  ' if cond else 'FAIL'} {label}")

    def clear(*wss):
        for w in wss:
            w.sent.clear()

    ws = {u: FakeWS() for u in ("alice", "bob", "carol", "dave")}
    for u, w in ws.items():
        social.presence.subscribe(w, f"c-{u}", u, u.title(), None)
    social._session_scope = FakeScope

    # alice hides from bob only
    social._hidden_cache["alice"] = {"bob"}

    print("\n-- presence broadcast skips the viewer I hide from --")
    sent = await social._broadcast_presence({"type": "presence_leave", "uid": "alice"}, "alice")
    check("reported as sent", sent is True)
    check("carol is told", types(ws["carol"]) == ["presence_leave"])
    check("bob is NOT told", types(ws["bob"]) == [])
    check("alice (excluded) is not told", types(ws["alice"]) == [])

    print("\n-- nobody hides: everyone is told (unchanged behaviour) --")
    clear(*ws.values())
    social._hidden_cache["carol"] = set()
    await social._broadcast_presence({"type": "presence_leave", "uid": "carol"}, "carol")
    check("alice told", types(ws["alice"]) == ["presence_leave"])
    check("bob told", types(ws["bob"]) == ["presence_leave"])

    print("\n-- the online list a viewer receives --")
    names = {o["uid"] for o in social._online_list_for("bob", {"alice"})}
    check("bob sees carol and dave only (not alice, not himself)", names == {"carol", "dave"})
    names = {o["uid"] for o in social._online_list_for("carol", set())}
    check("carol sees alice, bob and dave when nobody hides", names == {"alice", "bob", "dave"})

    print("\n-- typing --")
    clear(*ws.values())
    await social.handle_dm_chat_typing("c-alice", ws["alice"], {"peer_uid": "bob", "isTyping": True})
    check("bob never sees alice typing", types(ws["bob"]) == [])
    check("no typing timer armed for the hidden pair", ("alice", "bob") not in social._typing_timers)
    await social.handle_dm_chat_typing("c-alice", ws["alice"], {"peer_uid": "carol", "isTyping": True})
    check("carol still sees alice typing", types(ws["carol"]) == ["dm_typing"])
    social._typing_forget("alice", "carol")

    print("\n-- FAIL CLOSED: hide list cannot be read --")
    clear(*ws.values())
    social._hidden_cache.pop("dave", None)
    real_refresh = social._refresh_hidden

    async def refresh_fails(uid):
        return uid in social._hidden_cache

    social._refresh_hidden = refresh_fails
    sent = await social._broadcast_presence({"type": "presence_join", "uid": "dave"}, "dave")
    check("join is withheld (returns False)", sent is False)
    check("nobody was told", all(types(w) == [] for w in ws.values()))
    await social.handle_dm_chat_typing("c-dave", ws["dave"], {"peer_uid": "carol", "isTyping": True})
    check("typing is withheld too", types(ws["carol"]) == [] and ("dave", "carol") not in social._typing_timers)
    social._refresh_hidden = real_refresh
    FakeScope.rows = []
    sent = await social._broadcast_presence({"type": "presence_join", "uid": "dave"}, "dave")
    check("once the list can be read, the join goes out", sent is True and types(ws["carol"]) == ["presence_join"])

    print("\n-- the setter: flag ON --")
    saved = social.PRESENCE_HIDE_ENABLED
    social.PRESENCE_HIDE_ENABLED = True
    clear(*ws.values())
    social._hidden_cache["alice"] = set()
    FakeScope.friend, FakeScope.rows = False, []
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": True})
    check("not a friend: refused", "not_friends" in json.dumps(ws["alice"].sent))
    clear(*ws.values())
    FakeScope.friend, FakeScope.rows = True, ["bob"]
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": True})
    check("bob (now hidden from) is told alice left", types(ws["bob"]) == ["presence_leave"] and ws["bob"].sent[0]["uid"] == "alice")
    check("alice gets presence_hide_changed(hidden)", ws["alice"].sent[-1] == {"type": "presence_hide_changed", "peer_uid": "bob", "hidden": True})
    check("cache now holds bob", social._hidden_cache["alice"] == {"bob"})
    check("carol was not touched", types(ws["carol"]) == [])

    clear(*ws.values())
    FakeScope.rows = []
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": False})
    check("unhide: bob is told alice is back", types(ws["bob"]) == ["presence_join"] and ws["bob"].sent[0]["uid"] == "alice")
    check("cache empty again", social._hidden_cache["alice"] == set())

    print("\n-- hiding while away: no live event --")
    clear(*ws.values())
    social.presence.set_away("alice", True)
    FakeScope.rows = ["bob"]
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": True})
    check("bob gets nothing (already sees alice offline)", types(ws["bob"]) == [])
    social.presence.set_away("alice", False)

    print("\n-- the setter: flag OFF --")
    social.PRESENCE_HIDE_ENABLED = False
    clear(*ws.values())
    FakeScope.rows = []
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "carol", "hidden": True})
    check("a NEW hide is refused with feature_off", "feature_off" in json.dumps(ws["alice"].sent))
    clear(*ws.values())
    social._hidden_cache["alice"] = {"bob"}
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": False})
    check("UNHIDING still works", ws["alice"].sent[-1] == {"type": "presence_hide_changed", "peer_uid": "bob", "hidden": False})
    check("and the cache is updated", social._hidden_cache["alice"] == set())
    clear(*ws.values())
    await social.handle_presence_hide_set("c-alice", ws["alice"], {"peer_uid": "bob", "hidden": "false"})
    check('the string "false" is not treated as hide', "feature_off" not in json.dumps(ws["alice"].sent))
    social.PRESENCE_HIDE_ENABLED = saved

    print("\n-- unfriending drops the hide rows --")
    clear(*ws.values())
    FakeScope.log.clear()
    social._hidden_cache["alice"] = {"bob", "carol"}
    social._hidden_cache["bob"] = {"alice", "dave"}
    await social.handle_dm_unfriend("c-alice", ws["alice"], {"peer_uid": "bob"})
    stmts = [s for s in FakeScope.log if "presence_hidden" in s]
    check("a delete on presence_hidden was issued", any(s.lstrip().upper().startswith("DELETE") for s in stmts))
    check("alice no longer hides from bob in memory, still from carol", social._hidden_cache["alice"] == {"carol"})
    check("bob no longer hides from alice in memory, still from dave", social._hidden_cache["bob"] == {"dave"})

    print("\nALL OK" if ok else "\nFAILED")
    return ok


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(run()) else 1)
