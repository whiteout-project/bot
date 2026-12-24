"""The standing "what to post here" message that the bot keeps in its upload and ID channels."""
import logging
from contextlib import suppress

import discord

logger = logging.getLogger("bot")


async def find_info_messages(bot, channel, headings, tracked_id=None) -> list[discord.Message]:
    """The bot's own messages with one of `headings`: the pinned ones (50 at most) and the stored one."""
    def is_ours(message) -> bool:
        return (bot.user is not None and message.author.id == bot.user.id
                and any(heading in (message.content or "") for heading in headings))

    try:
        found = [message for message in await channel.pins() if is_ours(message)]
    except discord.HTTPException:
        found = []
    if tracked_id and not any(message.id == tracked_id for message in found):
        # Stored message may exist but be unpinned.
        with suppress(discord.HTTPException):
            message = await channel.fetch_message(tracked_id)
            if is_ours(message):
                found.append(message)
    return found


async def delete_messages(messages):
    for message in messages:
        with suppress(discord.HTTPException):
            await message.delete()


async def refresh_info_message(bot, channel, headings, tracked_id, content: str | None, pin: bool, reason: str):
    """Posts, edits and pins the channel's info message, and deletes older copies of it. Without `content`
    none stays. Returns the ID to store; a message that can't be posted or edited changes nothing."""
    found = await find_info_messages(bot, channel, headings, tracked_id)
    keep = None
    if content is not None:
        keep = (next((message for message in found if message.id == tracked_id), None)
                or max(found, key=lambda message: message.created_at, default=None))
    await delete_messages(message for message in found if message is not keep)
    if content is None:
        return None

    try:
        if keep is None:
            keep = await channel.send(content)
        elif keep.content != content:
            await keep.edit(content=content)
    except discord.HTTPException as e:
        logger.warning(f"Info message: cannot post or edit it in channel {channel.id}: {e}")
        return tracked_id

    with suppress(discord.HTTPException):
        if pin and not keep.pinned:
            await keep.pin(reason=reason)
        elif not pin and keep.pinned:
            await keep.unpin(reason=f"{reason} pin turned off")
    return keep.id
