"""
SQLAlchemy ORM models for the SyncAura Postgres data layer.

All models share the declarative Base from db.py so Alembic's
autogenerate picks up new tables and column changes consistently.

Phase 1: User.
Phase 2-4: UserFavorite, UserPlaylist, UserPlaylistSong, UserListenEvent.

Sync model conventions used across the Phase 2-4 tables:
  * `updated_at` is server-stamped on every upsert. Clients pull rows where
    `updated_at > last_sync` to incrementally hydrate.
  * `deleted_at` (nullable) is the tombstone — a row stays in the table
    after a delete so the deletion can replicate to other devices on
    their next pull. Clients prune locally when they see a tombstone.
  * Last-write-wins by `updated_at`. Server is authority on this clock.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
)
# Aliased to avoid shadowing inside class bodies — DmMessage and
# LoungeMessage both declare a `text` column, so referring to the SQL
# expression helper as `text(...)` inside their __table_args__ would
# resolve to the column's MappedColumn (Python class-body scoping) and
# blow up at import time.
from sqlalchemy import text as sql_text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from db import Base


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class User(Base):
    """A signed-in user identified by Firebase UID.

    Created/updated on every successful /auth/sync call. The Firebase token
    is the source of truth for identity — this row just lets us join the
    user against their synced data (favorites, playlists, history) and
    track when we last saw them.
    """
    __tablename__ = "users"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)  # Firebase UID
    email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    display_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    photo_url: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    last_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    # Flat key→value blob of the user's app settings (auto-download
    # toggle/threshold, wifi-only, client-extraction toggle, hum
    # on/off + consent, onboarding/prompt flags, display name). The
    # client owns the schema; the server just stores it. Conflict
    # resolution is last-write-wins on the embedded "_updated_at" key
    # (unix ms) — a push with an older "_updated_at" than what's stored
    # is ignored. Defaults to {} for users created before this column.
    settings_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    # Latest FCM device token for this user, persisted so DM push
    # notifications survive a server restart/redeploy. Without this the
    # token lived only in social.py's in-memory map and was wiped on
    # every deploy, so offline users stopped getting DM pushes until
    # they reopened the app and reconnected the social WebSocket.
    fcm_token: Mapped[str | None] = mapped_column(String(512), nullable=True)
    fcm_token_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # True once the user has uploaded their own avatar via
    # PATCH /users/me. /auth/sync's photo_url write is gated on
    # `not custom_photo` so Google sign-in never reverts a custom
    # avatar. See alembic 0009_user_avatar.
    custom_photo: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=sql_text("false"), default=False
    )
    # Epoch milliseconds of the last avatar change. Server appends
    # `?v={this}` to every emitted photo_url so Coil (URL-keyed
    # memory cache) + DmAvatarCache (sender-uid-keyed disk cache)
    # treat URL changes as cache misses. Firebase Storage doesn't
    # rotate its download-URL tokens on blob overwrite, so this is
    # the only reliable invalidation signal.
    photo_updated_at: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True
    )
    # Short user-set status string ("Studying", "Listening to X").
    # Renders next to display_name in PeerProfileSheet + friends
    # list + online users list. 100-char cap enforced by the
    # PATCH /users/me handler; empty string clears (converted to
    # NULL). See alembic 0010_user_status.
    status_text: Mapped[str | None] = mapped_column(
        String(100), nullable=True
    )

    def __repr__(self) -> str:
        return f"<User id={self.id} email={self.email}>"


class MutedPeer(Base):
    """One-way DM-notification mute: `user_uid` has silenced FCM
    pushes from `peer_uid`. In-app delivery + unread counts are
    unaffected. See alembic 0011_chat_ops."""
    __tablename__ = "muted_peers"

    user_uid: Mapped[str] = mapped_column(
        String(128), primary_key=True
    )
    peer_uid: Mapped[str] = mapped_column(
        String(128), primary_key=True
    )
    muted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    def __repr__(self) -> str:
        return f"<MutedPeer user={self.user_uid} peer={self.peer_uid}>"


class PresenceHidden(Base):
    """`user_uid` hides their online dot, last-seen and typing from `viewer_uid`.

    One-way and silent: the viewer is never told, they simply see the
    user as offline. Enforced server-side at every place presence leaves the
    server, so the viewer's app version does not matter. See alembic 0020."""
    __tablename__ = "presence_hidden"

    user_uid: Mapped[str] = mapped_column(String(128), primary_key=True)
    viewer_uid: Mapped[str] = mapped_column(String(128), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    def __repr__(self) -> str:
        return f"<PresenceHidden user={self.user_uid} viewer={self.viewer_uid}>"


class LyricsOffset(Base):
    """One person's timing correction for one set of lyrics.

    Keyed on the lyrics as well as the video. An offset is measured against
    a SPECIFIC set of lines; if the match later resolves to a different
    LRCLIB row the correction is meaningless and must not be applied, so
    `lyrics_hash` (source + line count + first line) scopes it. Without
    that the offset silently corrupts a different set of lyrics later.

    Rows are per-submitter rather than per-song because a shared offset
    written by whoever nudged last lets one sloppy drag break a song for
    everyone. Reading is in `_serve_offset`: a trusted submitter wins
    outright, otherwise a median needs three people to agree.

    See alembic 0015_lyrics_offsets.
    """
    __tablename__ = "lyrics_offsets"

    video_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    lyrics_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    uid: Mapped[str] = mapped_column(String(128), primary_key=True)
    # Signed: negative pulls the lines earlier, positive pushes them later.
    offset_ms: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    def __repr__(self) -> str:
        return f"<LyricsOffset {self.video_id} {self.offset_ms}ms by {self.uid[:8]}>"


class ChatClear(Base):
    """Per-thread one-sided "clear chat" cutoff. The snapshot for
    `user_uid` filters out messages with sent_at <= cleared_before_ts
    in the thread with `peer_uid`. Peer's view is unaffected. See
    alembic 0011_chat_ops."""
    __tablename__ = "chat_clears"

    user_uid: Mapped[str] = mapped_column(
        String(128), primary_key=True
    )
    peer_uid: Mapped[str] = mapped_column(
        String(128), primary_key=True
    )
    cleared_before_ts: Mapped[int] = mapped_column(
        BigInteger, nullable=False
    )

    def __repr__(self) -> str:
        return (
            f"<ChatClear user={self.user_uid} peer={self.peer_uid} "
            f"ts={self.cleared_before_ts}>"
        )


class DmDisappeared(Base):
    """Per-viewer disappearing-message dismissal (Snapchat-style).
    `user_uid` has dismissed `message_id` from THEIR OWN view (recorded
    when they leave a disappear-mode chat after reading). The snapshot
    filters these out of that user's history; the peer is untouched.
    A message is hard-deleted only when BOTH participants have a row
    here. See alembic 0013_dm_disappeared."""
    __tablename__ = "dm_disappeared"

    user_uid: Mapped[str] = mapped_column(
        String(128), primary_key=True
    )
    message_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True
    )

    def __repr__(self) -> str:
        return (
            f"<DmDisappeared user={self.user_uid} msg={self.message_id}>"
        )


class UserFavorite(Base):
    """A song the user has marked favorite, replicated from any device.

    Song metadata (title/uploader/etc.) is denormalized so a fresh install
    can rebuild the favorites list without first having to look up each
    videoId against the catalog. Tombstoned via `deleted_at`.
    """
    __tablename__ = "user_favorites"

    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    video_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    uploader: Mapped[str | None] = mapped_column(String(255), nullable=True)
    duration: Mapped[int | None] = mapped_column(Integer, nullable=True)
    thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    favorited_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    deleted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        Index("ix_user_favorites_user_updated", "user_id", "updated_at"),
    )


class UserPlaylist(Base):
    """A user-owned playlist, identified by a client-generated UUID.

    Local Room IDs are autoincrement Longs which aren't portable across
    devices, so each playlist also carries a `sync_id` (UUID generated on
    the client at creation time). The pair `(user_id, sync_id)` is the
    cross-device identity.

    `auto_backup_enabled` mirrors the per-playlist offline-backup toggle
    so the setting follows the user across devices.
    """
    __tablename__ = "user_playlists"

    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    sync_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    auto_backup_enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    deleted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        Index("ix_user_playlists_user_updated", "user_id", "updated_at"),
    )


class UserPlaylistSong(Base):
    """A song inside a user playlist, with cross-device position ordering.

    Composite PK is `(user_id, playlist_sync_id, video_id)`. Song metadata
    is denormalized for the same reason as UserFavorite. `position` is a
    sparse integer; reorders rewrite individual rows rather than the whole
    list.
    """
    __tablename__ = "user_playlist_songs"

    user_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    playlist_sync_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    video_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    uploader: Mapped[str | None] = mapped_column(String(255), nullable=True)
    duration: Mapped[int | None] = mapped_column(Integer, nullable=True)
    thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    added_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    deleted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        # FK to (user_id, playlist_sync_id) on user_playlists. Cascade so
        # deleting a playlist also tombstones its songs server-side.
        ForeignKeyConstraint(
            ["user_id", "playlist_sync_id"],
            ["user_playlists.user_id", "user_playlists.sync_id"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_user_playlist_songs_user_updated", "user_id", "updated_at"
        ),
    )


class UserListenEvent(Base):
    """Append-only log of every play event on every signed-in device.

    Unlike favorites / playlists, this table has no tombstones — events
    are immutable history. Clients write events in batches; server stamps
    `received_at` so out-of-order arrivals from offline-then-online clients
    are still queryable in a stable order.

    `played_at` is the client-reported wall clock (when the user actually
    pressed play). `received_at` is when the server saw the row.
    """
    __tablename__ = "user_listen_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    video_id: Mapped[str] = mapped_column(String(32), nullable=False)
    title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    uploader: Mapped[str | None] = mapped_column(String(255), nullable=True)
    duration: Mapped[int | None] = mapped_column(Integer, nullable=True)
    thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    played_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    duration_listened: Mapped[int | None] = mapped_column(Integer, nullable=True)
    completion_pct: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source: Mapped[str | None] = mapped_column(String(32), nullable=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (
        Index("ix_user_listen_events_user_received", "user_id", "received_at"),
    )


class UserDownload(Base):
    """Bookkeeping for a song the user has downloaded for offline play.

    The audio blob itself is NOT uploaded — only the metadata + flags, so
    a fresh install can show "you have N downloads in your account; tap to
    re-download" (the re-download flow is a later client feature). Same
    tombstone / last-write-wins conventions as user_favorites.

    Deliberately omitted vs. the client's `downloaded_songs` table:
      * `localPath` — device-specific, meaningless on another device
      * `downloadStatus` / `fileSize` are advisory; the client re-derives
        status locally (it's "remote / not downloaded here" after a pull)
    """
    __tablename__ = "user_downloads"

    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    video_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    uploader: Mapped[str | None] = mapped_column(String(255), nullable=True)
    duration: Mapped[int | None] = mapped_column(Integer, nullable=True)
    thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    file_size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    is_auto_downloaded: Mapped[bool] = mapped_column(
        Boolean, default=False, nullable=False
    )
    downloaded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    deleted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        Index("ix_user_downloads_user_updated", "user_id", "updated_at"),
    )


# ─────────────────────────────────────────────────────────────────────
# Social v1 — lounge, DMs, friendships
# ─────────────────────────────────────────────────────────────────────


def _ordered_pair(uid1: str, uid2: str) -> tuple[str, str]:
    """Return (uid_a, uid_b) sorted lex-ascending — the canonical pair
    ordering used by friendships and dm_thread_state."""
    return (uid1, uid2) if uid1 < uid2 else (uid2, uid1)


class Friendship(Base):
    """Two users who have crossed the DM stranger-gate.

    Created the moment either side taps Accept on a pending request —
    a single Accept is enough; mutual acceptance is not required. Once
    a row exists, subsequent dm_sends in either direction bypass the
    gate and land directly in the recipient's thread.

    `uid_a` is always lexicographically smaller than `uid_b` (CHECK
    constraint at the DB level) so we never get two rows for the same
    pair.
    """
    __tablename__ = "friendships"

    uid_a: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    uid_b: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    formed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (
        CheckConstraint("uid_a < uid_b", name="ck_friendships_uid_order"),
        Index("ix_friendships_uid_a", "uid_a"),
        Index("ix_friendships_uid_b", "uid_b"),
    )


class DmThreadState(Base):
    """Per-pair stranger-gate state for DMs.

    States:
      * 'pending_from_a' — uid_a sent first; uid_b has not yet acted.
      * 'pending_from_b' — uid_b sent first; uid_a has not yet acted.
      * 'accepted'       — either side accepted; a Friendship row also
                            exists. New messages flow as normal DMs.
      * 'declined_by_a'  — uid_a tapped Decline. Sender (uid_b) never
                            sees a read/delivered signal; their messages
                            sit in unread state forever from their side,
                            while uid_a's view only ever shows the
                            latest unread declined message.
      * 'declined_by_b'  — mirror of declined_by_a.

    The pair (uid_a, uid_b) is always stored with uid_a < uid_b.
    """
    __tablename__ = "dm_thread_state"

    uid_a: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    uid_b: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    state: Mapped[str] = mapped_column(String(32), nullable=False)
    # Conversation retention: 'keep' (default — full history persists) or
    # 'disappear' (messages deleted once the other party views + leaves
    # the chat). Either user can switch it; last-write-wins.
    retention_mode: Mapped[str] = mapped_column(
        String(16), default="keep", server_default="keep", nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (
        CheckConstraint("uid_a < uid_b", name="ck_dm_thread_uid_order"),
    )


class DmMessage(Base):
    """A single direct message between two users.

    Lifecycle:
      1. Insert with `read_at = NULL`. Server pushes to recipient over
         WS if connected, FCM otherwise.
      2. Recipient opens the thread → client sends `dm_read` → server
         sets `read_at = now()`.
      3. Periodic prune deletes rows where read_at is set + at least
         one hour has passed.

    Either `text`, `np_video_id`, or `share_moment` must be set
    (CHECK constraint) — a DM is text, a now-playing share card,
    a share-moment card, or any combination.

    Chat-parity fields (added in migration 0005):
      * reactions {emoji -> [uid, ...]} — matches room chat shape
      * reply_to_message_id — soft reference (no FK; replied-to may
        have been pruned, client renders a placeholder in that case)
      * edited_at — set when the sender edits their text
      * deleted — tombstone; row still rendered as "Message deleted"
      * share_moment — JSONB payload for share-moment cards
    """
    __tablename__ = "dm_messages"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    from_uid: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    to_uid: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    text: Mapped[str | None] = mapped_column(Text, nullable=True)
    np_video_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    np_title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    np_artist: Mapped[str | None] = mapped_column(String(255), nullable=True)
    np_thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    sent_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    read_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    reactions: Mapped[dict] = mapped_column(
        JSONB, default=dict, server_default=sql_text("'{}'::jsonb"), nullable=False
    )
    reply_to_message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    edited_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    deleted: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=sql_text("false"), nullable=False
    )
    share_moment: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    # System notice marker. NULL for normal messages; e.g.
    # 'retention_keep' / 'retention_disappear' for the inline
    # "X switched the conversation" banner. Event rows carry the mode
    # string in `text` (to satisfy the content CHECK) but the client
    # renders them from event_type, and the disappear sweep skips them.
    event_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    # R4 one-time photo (alembic 0012). NULL for non-photo messages.
    # photo_url is the Cloudinary secure_url; NULLed when the
    # recipient opens the message. view_once_status is 'sent' or
    # 'opened'.
    photo_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    view_once_status: Mapped[str | None] = mapped_column(
        String(16), nullable=True
    )
    # Persisted client-generated correlation id (audit fix #1).
    # Set by handle_dm_send when client supplies it; used in the
    # dm_view_once_opened broadcast so the sender's client can
    # match the row by nonce when its optimistic id hasn't been
    # swapped yet.
    client_nonce: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )

    __table_args__ = (
        CheckConstraint(
            "text IS NOT NULL OR np_video_id IS NOT NULL "
            "OR share_moment IS NOT NULL OR photo_url IS NOT NULL "
            "OR view_once_status IS NOT NULL",
            name="ck_dm_messages_has_content",
        ),
        # Partial indexes on unread rows — hot path for snapshot / WS
        # reconnect catch-up.
        Index(
            "ix_dm_messages_to_unread",
            "to_uid",
            "sent_at",
            postgresql_where=sql_text("read_at IS NULL"),
        ),
        Index(
            "ix_dm_messages_from_unread",
            "from_uid",
            "sent_at",
            postgresql_where=sql_text("read_at IS NULL"),
        ),
    )


class LoungeMessage(Base):
    """A message posted in the global lounge.

    `from_name` / `from_avatar_url` are snapshots at send-time so old
    messages keep their original identity even if the user later
    renames or signs out of Google. Retention: a periodic prune task
    keeps only the most recent 200 rows.

    Either `text` or `np_video_id` must be set — a lounge post is
    either chat text, a now-playing share card, or both.
    """
    __tablename__ = "lounge_messages"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    from_uid: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    from_name: Mapped[str] = mapped_column(String(255), nullable=False)
    from_avatar_url: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    text: Mapped[str | None] = mapped_column(Text, nullable=True)
    np_video_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    np_title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    np_artist: Mapped[str | None] = mapped_column(String(255), nullable=True)
    np_thumbnail: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    sent_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    # Chat-parity fields (migration 0006). Lounge intentionally does
    # NOT get edit / delete / typing — see migration docstring.
    reactions: Mapped[dict] = mapped_column(
        JSONB, default=dict, server_default=sql_text("'{}'::jsonb"), nullable=False
    )
    reply_to_message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    __table_args__ = (
        CheckConstraint(
            "text IS NOT NULL OR np_video_id IS NOT NULL",
            name="ck_lounge_messages_has_content",
        ),
        # Newest-first read pattern for the snapshot's "last 200".
        Index("ix_lounge_messages_sent_at_desc", sql_text("sent_at DESC")),
    )


class PlaybackErrorLog(Base):
    """A playback / download failure reported by a device.

    Devices POST these to /log/playback-error with a tail of their in-memory
    DebugLogger buffer attached, so a remote failure can be diagnosed without
    pulling adb logs off the handset.

    Durable copy of what used to live only in a process-local ring buffer and
    a JSONL file on the instance disk — both of which are wiped by every
    Render redeploy, i.e. exactly when a release is most worth watching.

    Deliberately NOT linked to `users`: reports are anonymous device
    diagnostics and must keep working for signed-out users, so `device_id` is
    a plain column with no FK.
    """
    __tablename__ = "playback_error_logs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    device_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    device_model: Mapped[str | None] = mapped_column(String(128), nullable=True)
    android_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    app_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    app_version_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    network: Mapped[str | None] = mapped_column(String(32), nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(64), nullable=True)
    song_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    song_title: Mapped[str | None] = mapped_column(String(512), nullable=True)
    message: Mapped[str | None] = mapped_column(Text, nullable=True)
    recent_logs: Mapped[str | None] = mapped_column(Text, nullable=True)
    client_ip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # Stamped from the same value written into the in-memory ring so the two
    # sources dedupe cleanly when the viewer merges them.
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (
        Index("ix_playback_error_logs_received", "received_at"),
        Index("ix_playback_error_logs_device_received", "device_id", "received_at"),
        Index("ix_playback_error_logs_type_received", "error_type", "received_at"),
    )


class AppConfigKV(Base):
    """Tiny key→JSON config store for runtime-editable server settings
    (morning-push schedule, line pools, …). Unlike the in-memory
    ANNOUNCEMENT_CONFIG pattern this survives redeploys, which is the whole
    point: copy and schedule tweaks must not need a deploy."""

    __tablename__ = "app_config"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    # JSON blob as text — values are small (a few KB of line templates).
    value: Mapped[str | None] = mapped_column(Text, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )


class UserFcmToken(Base):
    """Per-ACCOUNT FCM tokens for engagement pushes (morning push).

    Distinct from the room-scoped register_fcm_token store, which is keyed
    by room client id and unauthenticated. One row per device token; a uid
    may hold several (phone + tablet). `enabled` mirrors the in-app
    "Daily morning song" toggle — a disabled row keeps the token (so the
    toggle can flip back without a re-register) but the picker skips it."""

    __tablename__ = "user_fcm_tokens"

    token: Mapped[str] = mapped_column(String(512), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    device: Mapped[str | None] = mapped_column(String(128), nullable=True)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=sql_text("true")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (Index("ix_user_fcm_tokens_user", "user_id"),)


class MorningPushLog(Base):
    """One row per morning-push notification actually handed to FCM.
    Doubles as the per-day dedupe (user_id + sent_date) and the
    "don't repeat yesterday's song" lookup."""

    __tablename__ = "morning_push_log"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    sent_date: Mapped[str] = mapped_column(String(10), nullable=False)  # IST yyyy-mm-dd
    video_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    title: Mapped[str | None] = mapped_column(String(256), nullable=True)
    body: Mapped[str | None] = mapped_column(String(512), nullable=True)
    status: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (
        Index("ix_morning_push_log_user_date", "user_id", "sent_date"),
        Index("ix_morning_push_log_date", "sent_date"),
    )


class MorningPushDraft(Base):
    """A generated-but-not-sent morning batch awaiting admin approval.
    `payload` is the full JSON list of rendered per-user messages, so what
    was previewed is byte-for-byte what gets sent on approval."""

    __tablename__ = "morning_push_drafts"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=sql_text("'pending'")
    )
    payload: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )


class MomentShare(Base):
    """A shared "moment": a pointer to a window of a song (video_id +
    start/end + optional lyric lines + note) behind a short public id, so it
    can be sent OUTSIDE the app as a link (/share/moment/<id>).

    Same payload shape the DM dedication uses (sanitised by
    social._sanitize_dedication), stored whole in `payload` — the row is a
    pointer, never audio. `user_id` is the sender, kept for rate limiting
    and so a future "my links" / revoke feature has an owner to key on."""

    __tablename__ = "moment_shares"

    id: Mapped[str] = mapped_column(String(16), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    __table_args__ = (Index("ix_moment_shares_user_created", "user_id", "created_at"),)
