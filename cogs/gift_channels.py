"""Gift code settings per alliance: automatic redemption, the gift code channel, its history scan and the results post."""

import discord

from . import ui_v2
from .gift_views import member_counts
from .pimp_my_bot import theme, menu_timeout, count_text

SCAN_LIMIT = 75  # messages, see gift_redemption.scan_historical_messages
RESULTS = (("success", "Redeemed", "verifiedIcon"), ("already", "Already Redeemed", "giftIcon"),
           ("failed", "Failed", "deniedIcon"))


async def show_alliance_settings(cog, interaction: discord.Interaction):
    alliances = await cog.get_available_alliances(interaction)
    await AllianceGiftSettingsView(cog, interaction.user.id, alliances).display(interaction)


def set_auto_redemption(cog, alliance_ids, enabled: bool):
    """Turning it on puts an alliance without a priority last. Turning it off keeps its priority."""
    for alliance_id in alliance_ids:
        if enabled:
            cog.cursor.execute("SELECT COALESCE(MAX(priority), 0) + 1 FROM giftcodecontrol")
            cog.cursor.execute(
                """
                INSERT INTO giftcodecontrol (alliance_id, status, priority)
                VALUES (?, 1, ?)
                ON CONFLICT(alliance_id)
                DO UPDATE SET status = 1,
                    priority = CASE WHEN giftcodecontrol.priority = 0 THEN excluded.priority ELSE giftcodecontrol.priority END
                """, (alliance_id, cog.cursor.fetchone()[0]))
        else:
            cog.cursor.execute(
                """
                INSERT INTO giftcodecontrol (alliance_id, status)
                VALUES (?, 0)
                ON CONFLICT(alliance_id) DO UPDATE SET status = 0
                """, (alliance_id,))
    cog.conn.commit()


class AllianceGiftSettingsView(ui_v2.MenuLayout):
    """An overview of every alliance, or all gift code settings of the picked one."""

    ALL = "all"

    def __init__(self, cog, original_user_id, alliances):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliances = dict(alliances)
        self.alliance_id: int | None = None
        self.page = 0
        self._build()

    # --- Stored settings ---

    def _auto(self) -> set[int]:
        self.cog.cursor.execute("SELECT alliance_id FROM giftcodecontrol WHERE status = 1")
        return {aid for (aid,) in self.cog.cursor.fetchall()}

    def _channels(self) -> dict[int, int]:
        self.cog.cursor.execute("SELECT alliance_id, channel_id FROM giftcode_channel")
        return dict(self.cog.cursor.fetchall())

    def _results(self) -> dict:
        from .gift_redemption import get_summary_settings
        return get_summary_settings(self.cog, self.alliance_id)

    # --- Screens ---

    def _build(self, notice: str = ""):
        members = member_counts()
        overview = [discord.SelectOption(label="All alliances", value=self.ALL, emoji=theme.globeIcon,
                                         description="Overview", default=self.alliance_id is None)]
        self.show(
            ui_v2.header(theme.allianceIcon, "Alliance Gift Code Settings"),
            *ui_v2.paged_select(
                "Select an alliance",
                [discord.SelectOption(label=name[:100], value=str(aid), emoji=theme.allianceIcon,
                                      description=count_text(members.get(str(aid), 0), "member"),
                                      default=aid == self.alliance_id) for aid, name in self.alliances.items()],
                self._pick, self.page, self._turn, name="Alliances", extra=overview, empty="No alliances"),
            *(self._overview() if self.alliance_id is None else self._settings()),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    def _overview(self) -> list:
        if not self.alliances:
            return [ui_v2.text("You don't have access to any alliances.")]
        auto, channels = self._auto(), self._channels()
        lines = [f"{theme.verifiedIcon if aid in auto else theme.deniedIcon} **{name}**"
                 + (f" · <#{channels[aid]}>" if aid in channels else "") for aid, name in self.alliances.items()]
        return [
            ui_v2.text(f"{theme.giftIcon} **Automatic Redemption**\n-# With each alliance's gift code channel"),
            ui_v2.listing(lines),
            ui_v2.row(ui_v2.button("Turn On for All", self._all_on, style=discord.ButtonStyle.success,
                                   disabled=auto.issuperset(self.alliances)),
                      ui_v2.button("Turn Off for All", self._all_off, disabled=auto.isdisjoint(self.alliances))),
        ]

    def _settings(self) -> list:
        channel_id = self._channels().get(self.alliance_id)
        channel = self.cog.bot.get_channel(channel_id) if channel_id else None
        channel_picker = discord.ui.ChannelSelect(
            placeholder="Pick a channel…", default_values=[channel] if channel else [],
            channel_types=[discord.ChannelType.text, discord.ChannelType.news])
        channel_picker.callback = self._on_channel
        results = self._results()
        blocks = [
            ui_v2.setting_row(theme.giftIcon, "Automatic Redemption", "Redeems new codes for every member",
                              ui_v2.toggle_button(self.alliance_id in self._auto(), self._toggle_auto)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.announceIcon, "Gift Code Channel",
                              "The saved channel no longer exists" if channel_id and not channel
                              else "Codes posted here are added to the bot",
                              ui_v2.button("Remove", self._remove_channel, disabled=not channel_id)),
            ui_v2.row(channel_picker),
            ui_v2.note("Follow the official WOS #giftcodes channel there to get new codes quickly"),
            ui_v2.setting_row(theme.searchIcon, "Channel History",
                              f"Look for codes in the last {SCAN_LIMIT} messages",
                              ui_v2.button("Scan", self._confirm_scan, style=discord.ButtonStyle.primary,
                                           disabled=not channel)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.listIcon, "Results Post", "Lists the players after each redemption",
                              ui_v2.toggle_button(bool(results["enabled"]), self._toggle_results)),
        ]
        if results["enabled"]:
            blocks.append(ui_v2.select(
                "Players to list…",
                [discord.SelectOption(label=label, value=key, emoji=getattr(theme, icon), default=bool(results[key]))
                 for key, label, icon in RESULTS],
                self._pick_results, max_values=len(RESULTS)))
        return blocks

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        self.alliance_id = None if value == self.ALL else int(value)
        await self.refresh(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_settings_menu(interaction)

    # --- Changes ---

    async def _all_on(self, interaction: discord.Interaction):
        set_auto_redemption(self.cog, self.alliances, True)
        await self.refresh(interaction)

    async def _all_off(self, interaction: discord.Interaction):
        set_auto_redemption(self.cog, self.alliances, False)
        await self.refresh(interaction)

    async def _toggle_auto(self, interaction: discord.Interaction):
        set_auto_redemption(self.cog, [self.alliance_id], self.alliance_id not in self._auto())
        await self.refresh(interaction)

    async def _on_channel(self, interaction: discord.Interaction):
        self.cog.cursor.execute("INSERT OR REPLACE INTO giftcode_channel (alliance_id, channel_id) VALUES (?, ?)",
                                (self.alliance_id, int(interaction.data["values"][0])))
        self.cog.conn.commit()
        await self.refresh(interaction)

    async def _remove_channel(self, interaction: discord.Interaction):
        self.cog.cursor.execute("DELETE FROM giftcode_channel WHERE alliance_id = ?", (self.alliance_id,))
        self.cog.conn.commit()
        await self.refresh(interaction)

    async def _toggle_results(self, interaction: discord.Interaction):
        from .gift_redemption import set_summary_settings
        results = self._results()
        changes = {"enabled": not results["enabled"]}
        # Sensible default on first enable: list the failed players (the ones that need action).
        if changes["enabled"] and not any(results[key] for key, _, _ in RESULTS):
            changes["failed"] = True
        set_summary_settings(self.cog, self.alliance_id, **changes)
        await self.refresh(interaction)

    async def _pick_results(self, interaction: discord.Interaction):
        from .gift_redemption import set_summary_settings
        picked = interaction.data["values"]
        set_summary_settings(self.cog, self.alliance_id, **{key: key in picked for key, _, _ in RESULTS})
        await self.refresh(interaction)

    # --- History scan ---

    async def _confirm_scan(self, interaction: discord.Interaction):
        self.show(
            ui_v2.header(theme.searchIcon, "Scan Channel History"),
            ui_v2.text(f"The bot looks for gift codes in the last {SCAN_LIMIT} messages of "
                       f"<#{self._channels()[self.alliance_id]}>, checks them, and posts the results there."),
            ui_v2.note("Works best in a channel that is only used for gift codes"),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._cancel_scan, emoji=theme.backIcon),
                      ui_v2.button("Start Scan", self._scan, emoji=theme.searchIcon,
                                   style=discord.ButtonStyle.success)))
        await self.display(interaction)

    async def _cancel_scan(self, interaction: discord.Interaction):
        await self.refresh(interaction)

    async def _scan(self, interaction: discord.Interaction):
        channel = self.cog.bot.get_channel(self._channels().get(self.alliance_id))
        if channel is None:
            await self.refresh(interaction, f"{theme.deniedIcon} The gift code channel couldn't be found.")
            return
        self.show(ui_v2.header(theme.refreshIcon, "Scanning Channel History"),
                  ui_v2.text(f"Looking for gift codes in {channel.mention}…"))
        await self.display(interaction)

        found = await self.cog.scan_historical_messages(channel, self.alliance_id)
        checked = list(found.get("validation_results", {}).values())
        counts = [
            (theme.verifiedIcon, "New and working", checked.count(True)),
            (theme.deniedIcon, "New but invalid", checked.count(False)),
            (theme.verifiedIcon, "Already known, working", len(found.get("existing_valid", []))),
            (theme.deniedIcon, "Already known, invalid", len(found.get("existing_invalid", []))),
            (theme.warnIcon, "Still being checked", checked.count(None) + len(found.get("existing_pending", []))),
        ]
        total = found.get("total_codes_found", 0)
        self.show(
            ui_v2.header(theme.verifiedIcon, "Scan Complete"),
            ui_v2.text(f"Found **{count_text(total, 'gift code')}** in "
                       f"{count_text(found.get('messages_scanned', 0), 'message')} in {channel.mention}."),
            *([ui_v2.separator(),
               ui_v2.text("\n".join(f"{icon} **{label}:** {count}" for icon, label, count in counts if count)),
               ui_v2.note("The channel has the full results")] if total else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._cancel_scan, emoji=theme.backIcon)),
            color=theme.emColor3)
        await self.display(interaction)
