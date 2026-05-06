import logging

from coder_scaletest.coder.client import CoderClient
from coder_scaletest.coder.models import User

log = logging.getLogger(__name__)


def _split_key(minted: str) -> tuple[str, str]:
    """Coder returns 'key' as 'kid-tok'; we need kid for revocation.

    When the minted string contains a token suffix (>=2 hyphens, e.g. 'kid-a-tok'),
    everything before the last hyphen is the kid. When the caller already passed a
    bare kid (e.g. 'kid-a'), use the whole string as the kid.
    """
    if minted.count("-") >= 2:
        kid, _, _ = minted.rpartition("-")
        return kid, minted
    return minted, minted


async def mint_tokens(client: CoderClient, users: list[User], out: dict[str, str]) -> None:
    """Mint a per-user session token for each user, writing into `out` as we go.

    `out` is populated incrementally — a partial failure leaves successfully-minted
    tokens in place so they can be revoked in cleanup. The first failure raises.
    """
    for user in users:
        minted = await client.mint_user_key(user.username)
        out[user.username] = minted
        log.info("minted per-user token for %s", user.username)


async def revoke_tokens(client: CoderClient, tokens: dict[str, str]) -> None:
    """Best-effort revocation. Logs but never raises — cleanup must always finish."""
    for username, minted in tokens.items():
        kid, _ = _split_key(minted)
        try:
            await client.revoke_user_key(username, kid)
            log.info("revoked per-user token for %s", username)
        except Exception as e:
            log.warning("failed to revoke token for %s: %s", username, e)
