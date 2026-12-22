"""
The Permissions menu: which people and Discord roles manage the bot, and what they may do.
"""
import asyncio
from datetime import datetime

import discord

from . import ui_v2
from .permission_handler import (
    PermissionManager, TIER_ALLIANCE, TIER_GLOBAL, TIER_NONE, TIER_OWNER, TIER_SERVER,
)
from .pimp_my_bot import count_text, menu_timeout, theme

PER_PAGE = 25
TIER_NAMES = {TIER_OWNER: "Bot Owner", TIER_GLOBAL: "Global Admin", TIER_SERVER: "Server Admin",
              TIER_ALLIANCE: "Alliance Admin", TIER_NONE: "No access"}
TIER_SCOPES = {
    TIER_OWNER: "Everything, and can't be removed",
    TIER_GLOBAL: "Every alliance on every server, plus these permissions",
    TIER_SERVER: "All alliances of their Discord server",
    TIER_ALLIANCE: "Only the alliances you pick",
}


def tier_icon(tier: str) -> str:
    return {TIER_OWNER: theme.crownIcon, TIER_GLOBAL: theme.medalIcon, TIER_SERVER: theme.shieldIcon,
            TIER_ALLIANCE: theme.pinIcon}.get(tier, theme.userIcon)


def tier_text(grant: dict) -> str:
    alliances = f" ({count_text(grant['alliance_count'], 'alliance')})" if grant["tier"] == TIER_ALLIANCE else ""
    return TIER_NAMES[grant["tier"]] + alliances


async def user_name(bot, user_id: int) -> str:
    user = bot.get_user(user_id)
    if user is None:
        try:
            user = await bot.fetch_user(user_id)
        except discord.HTTPException:
            return f"User {user_id}"
    return user.display_name


class UserGrants:
    """People with a permission of their own."""
    word, ADD, SET, REMOVE = "admin", "add_admin", "set_tier", "remove_admin"

    def __init__(self, bot):
        self.bot = bot

    def everyone(self) -> list[dict]:
        return PermissionManager.list_admins()

    async def name(self, grant: dict) -> str:
        return await user_name(self.bot, grant["id"])

    def mention(self, target_id: int) -> str:
        return f"<@{target_id}>"

    def tier(self, target_id: int) -> str:
        return PermissionManager.get_tier(target_id)

    def alliances(self, target_id: int) -> list[int]:
        return PermissionManager.get_admin_alliance_assignments(target_id)

    def describe(self, target_id: int) -> str:
        return PermissionManager.describe_state(target_id)

    def add(self, grant: dict, tier: str, alliance_ids):
        PermissionManager.add_admin(grant["id"], tier=tier, alliance_ids=alliance_ids)

    def change(self, target_id: int, tier: str, alliance_ids):
        PermissionManager.set_tier(target_id, tier, alliance_ids=alliance_ids)

    def remove(self, target_id: int):
        PermissionManager.remove_admin(target_id)


class RoleGrants:
    """Discord roles that give a permission to everyone who has them."""
    word, ADD, SET, REMOVE = "role", "role_add", "role_set_tier", "role_remove"

    def __init__(self, bot):
        self.bot = bot

    def everyone(self) -> list[dict]:
        return [{**grant, "id": grant["role_id"]} for grant in PermissionManager.list_role_grants()]

    async def name(self, grant: dict) -> str:
        guild = self.bot.get_guild(grant["guild_id"]) if grant["guild_id"] else None
        role = guild.get_role(grant["id"]) if guild else None
        return role.name if role else f"Role {grant['id']}"  # a deleted role can still be removed

    def mention(self, target_id: int) -> str:
        return f"<@&{target_id}>"

    def tier(self, target_id: int) -> str:
        return PermissionManager.get_role_tier(target_id)

    def alliances(self, target_id: int) -> list[int]:
        return PermissionManager.get_role_alliance_assignments(target_id)

    def describe(self, target_id: int) -> str:
        return PermissionManager.describe_role_state(target_id)

    def add(self, grant: dict, tier: str, alliance_ids):
        PermissionManager.add_role_grant(grant["id"], grant["guild_id"], tier=tier, alliance_ids=alliance_ids)

    def change(self, target_id: int, tier: str, alliance_ids):
        PermissionManager.set_role_tier(target_id, tier, alliance_ids=alliance_ids)

    def remove(self, target_id: int):
        PermissionManager.remove_role_grant(target_id)


async def show_permissions(cog, interaction: discord.Interaction, notice: str = ""):
    """Opens the list of admins. Looking up their names can take a while, so the click is answered first."""
    if not interaction.response.is_done():
        await interaction.response.defer()
    await AdminListView(cog, interaction.user.id).refresh(interaction, notice)


async def _global_only(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_admin(interaction.user.id)[1]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can manage permissions.")
    return False


class PermissionScreen(ui_v2.MenuLayout):
    def __init__(self, cog, user_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await _global_only(interaction)


class GrantListView(PermissionScreen):
    """The people or the roles with a permission, with a dropdown to open one and a picker to add one."""

    source: type

    def __init__(self, cog, user_id: int):
        super().__init__(cog, user_id)
        self.grants_of = self.source(cog.bot)
        self.grants, self.names, self.page = [], {}, 0

    def _head(self) -> list[discord.ui.Item]:
        raise NotImplementedError

    def _foot(self) -> list[discord.ui.Item]:
        raise NotImplementedError

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self.grants = self.grants_of.everyone()
        names = await asyncio.gather(*(self.grants_of.name(grant) for grant in self.grants))
        self.names = {grant["id"]: name for grant, name in zip(self.grants, names)}
        self.page = min(self.page, max(0, (len(self.grants) - 1) // PER_PAGE))
        self._build(notice)
        await self.display(interaction)

    def _build(self, notice: str = ""):
        word = self.grants_of.word
        shown = self.grants[self.page * PER_PAGE:(self.page + 1) * PER_PAGE]
        self.show(
            *self._head(),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.listing([f"{tier_icon(g['tier'])} **{discord.utils.escape_markdown(self.names[g['id']])}** · "
                           f"{tier_text(g)}" for g in shown] or [f"No {word}s yet."], f"{word}s", 2500),
            *(ui_v2.paged_select(f"Open {'an' if word == 'admin' else 'a'} {word}", [
                discord.SelectOption(label=self.names[g["id"]][:100], value=str(g["id"]), description=tier_text(g),
                                     emoji=tier_icon(g["tier"]) or None) for g in self.grants],
                self._on_open, self.page, self._on_page) if self.grants else []),
            ui_v2.row(self._picker()),
            ui_v2.separator(),
            *self._foot())

    def _picker(self) -> discord.ui.Item:
        raise NotImplementedError

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _on_open(self, interaction: discord.Interaction):
        target_id = int(interaction.data["values"][0])
        grant = next(g for g in self.grants if g["id"] == target_id)
        await GrantView(self, grant, self.names[target_id]).display(interaction)

    async def _add(self, interaction: discord.Interaction, grant: dict):
        if self.grants_of.tier(grant["id"]) != TIER_NONE:
            await ui_v2.tell(interaction, f"{theme.warnIcon} {self.grants_of.mention(grant['id'])} is already on the "
                                          f"list. Open it from the dropdown to change it.")
            return
        await GrantView(self, grant, await self.grants_of.name(grant), is_new=True).display(interaction)


class AdminListView(GrantListView):
    """Settings Menu -> Permissions."""
    source = UserGrants

    def _head(self):
        owner = next((g for g in self.grants if g["tier"] == TIER_OWNER), None)
        blocks = [ui_v2.header(theme.lockIcon, "Permissions")]
        if owner is None:
            blocks.append(ui_v2.setting_row(
                theme.crownIcon, "Bot Owner", "Nobody yet. The first Global Admin to claim it becomes the owner.",
                ui_v2.button("Claim", self._claim, style=discord.ButtonStyle.success)))
        return [*blocks, ui_v2.note("\n-# ".join(
            f"{tier_icon(tier)} {TIER_NAMES[tier]}: {scope}" for tier, scope in TIER_SCOPES.items())),
            ui_v2.separator()]

    def _picker(self):
        picker = discord.ui.UserSelect(placeholder="Add an admin")
        picker.callback = self._on_user
        return picker

    def _foot(self):
        roles = len(PermissionManager.list_role_grants())
        return [ui_v2.open_row(theme.membersIcon, "Roles", f"{count_text(roles, 'Discord role')} with admin access"
                               if roles else "Give a Discord role admin access", self._roles),
                ui_v2.open_row(theme.documentIcon, "Audit Log", "Who changed which permission, and when", self._audit),
                ui_v2.separator(),
                ui_v2.row(ui_v2.button("Main Menu", self.cog.show_main_menu, emoji=theme.homeIcon))]

    async def _claim(self, interaction: discord.Interaction):
        claimed = PermissionManager.claim_owner(interaction.user.id)
        await self.refresh(interaction, f"{theme.crownIcon} You're the Bot Owner now." if claimed else "")

    async def _on_user(self, interaction: discord.Interaction):
        await self._add(interaction, {"id": int(interaction.data["values"][0])})

    async def _roles(self, interaction: discord.Interaction):
        await RoleListView(self.cog, self.original_user_id).refresh(interaction)

    async def _audit(self, interaction: discord.Interaction):
        view = AuditLogView(self.cog, interaction.user.id)
        await interaction.response.send_message(view=view, ephemeral=True, allowed_mentions=ui_v2.NO_PINGS)


class RoleListView(GrantListView):
    """Permissions -> Roles."""
    source = RoleGrants

    def _head(self):
        return [ui_v2.header(theme.membersIcon, "Admin Roles"),
                ui_v2.note("Everyone with one of these Discord roles gets its access. Someone with several "
                           "permissions has the widest one."),
                ui_v2.separator()]

    def _picker(self):
        picker = discord.ui.RoleSelect(placeholder="Add a role")
        picker.callback = self._on_role
        return picker

    def _foot(self):
        return [ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon))]

    async def _on_role(self, interaction: discord.Interaction):
        await self._add(interaction, {"id": int(interaction.data["values"][0]), "guild_id": interaction.guild_id})

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_permissions(interaction)


class GrantView(PermissionScreen):
    """One admin or role: its tier and alliances. Also used to add a new one."""

    def __init__(self, parent: GrantListView, grant: dict, name: str, is_new: bool = False):
        super().__init__(parent.cog, parent.original_user_id)
        self.parent_menu, self.grants_of = parent, parent.grants_of
        self.grant, self.name, self.is_new = grant, name, is_new
        self.target_id = grant["id"]
        self.saved_tier = self.grants_of.tier(self.target_id)
        self.saved_alliances = [str(aid) for aid in self.grants_of.alliances(self.target_id)]
        self.is_first = is_new and self.grants_of.word == "admin" and not parent.grants  # becomes the owner
        self.tier = (TIER_GLOBAL if self.is_first else TIER_SERVER) if is_new else self.saved_tier
        self.picked = list(self.saved_alliances)
        self.page = 0
        self.alliances = [discord.SelectOption(label=label[:100], value=str(aid))
                          for aid, label in PermissionManager.list_alliances()]
        self._build()

    def _build(self, notice: str = ""):
        is_owner = self.saved_tier == TIER_OWNER
        names = {option.value: option.label for option in self.alliances}
        lines = [f"{self.grants_of.mention(self.target_id)} · `{self.target_id}`"]
        if self.is_new:
            lines.append("Pick what they may manage." if not self.is_first
                         else "The first admin becomes the Bot Owner.")
        else:
            lines.append(f"{tier_icon(self.saved_tier)} **{TIER_NAMES[self.saved_tier]}** · "
                         f"{TIER_SCOPES[self.saved_tier] if self.saved_tier != TIER_ALLIANCE else 'Only these alliances'}")
        if self.tier == TIER_ALLIANCE and self.picked:
            shown = [f"`{names.get(aid, f'#{aid}')}`" for aid in self.picked[:40]]
            more = len(self.picked) - len(shown)
            lines.append(f"{theme.allianceIcon} {', '.join(shown)}{f' and {more} more' if more else ''}")
        blocks = [ui_v2.header(theme.addIcon if self.is_new else tier_icon(self.saved_tier),
                               f"Add {self.name}" if self.is_new else self.name),
                  ui_v2.text("\n".join([notice] * bool(notice) + lines)), ui_v2.separator()]
        if not is_owner:
            blocks.append(ui_v2.select("Pick a tier", [
                discord.SelectOption(label=TIER_NAMES[tier], value=tier, description=TIER_SCOPES[tier],
                                     emoji=tier_icon(tier) or None, default=tier == self.tier)
                for tier in (TIER_GLOBAL, TIER_SERVER, TIER_ALLIANCE)], self._on_tier))
            if self.tier == TIER_ALLIANCE:
                for option in self.alliances:
                    option.default = option.value in self.picked
                blocks += ui_v2.paged_select("Pick alliances", self.alliances, self._on_alliances, self.page,
                                             self._on_page, name="Alliances", empty="No alliances yet", multi=True)
        elif self.target_id == self.original_user_id:
            blocks.append(ui_v2.setting_row(theme.crownIcon, "Transfer Ownership", "Make another Global Admin the owner",
                                            ui_v2.button("Transfer", self._transfer,
                                                         style=discord.ButtonStyle.primary)))
        else:
            blocks.append(ui_v2.note("Only the owner can hand over ownership."))
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if self.is_new:
            buttons.append(ui_v2.button("Add", self._save, emoji=theme.addIcon, style=discord.ButtonStyle.success))
        elif not is_owner:
            unchanged = self.tier == self.saved_tier and set(self.picked) == set(self.saved_alliances)
            buttons += [ui_v2.button("Save", self._save, emoji=theme.saveIcon, disabled=unchanged,
                                     style=discord.ButtonStyle.success),
                        ui_v2.button("Remove", self._ask_remove, emoji=theme.trashIcon,
                                     style=discord.ButtonStyle.danger)]
        self.show(*blocks, ui_v2.separator(), ui_v2.row(*buttons))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _on_tier(self, interaction: discord.Interaction):
        self.tier = interaction.data["values"][0]
        self.picked = list(self.saved_alliances) if self.tier == TIER_ALLIANCE else []
        await self.refresh(interaction)

    async def _on_alliances(self, interaction: discord.Interaction):
        self.picked = ui_v2.repick(self.alliances, self.page, interaction.data["values"], self.picked)
        await self.refresh(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _change(self, interaction: discord.Interaction, action: str, change, result: str):
        """Makes a change, writes it to the audit log and returns to the list."""
        before = self.grants_of.describe(self.target_id)
        try:
            change()
        except ValueError as e:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {e}")
            return
        after = "removed" if action == self.grants_of.REMOVE else self.grants_of.describe(self.target_id)
        PermissionManager.log_change(interaction.user.id, action, self.target_id, before, after)
        await self.parent_menu.refresh(interaction, f"{theme.verifiedIcon} **{self.name}** {result}")

    async def _save(self, interaction: discord.Interaction):
        if self.tier == TIER_ALLIANCE and not self.picked:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Pick at least one alliance, or another tier.")
            return
        alliances = [int(aid) for aid in self.picked] if self.tier == TIER_ALLIANCE else None
        if self.is_new:
            tier = TIER_OWNER if self.is_first else self.tier
            await self._change(interaction, self.grants_of.ADD,
                               lambda: self.grants_of.add(self.grant, self.tier, alliances),
                               f"added as {TIER_NAMES[tier]}.")
        else:
            await self._change(interaction, self.grants_of.SET,
                               lambda: self.grants_of.change(self.target_id, self.tier, alliances),
                               f"is now {TIER_NAMES[self.tier]}.")

    async def _ask_remove(self, interaction: discord.Interaction):
        is_last = self.saved_tier == TIER_GLOBAL and PermissionManager.count_globals() <= 1
        if is_last and self.target_id == interaction.user.id:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} You're the last Global Admin. Make someone else a "
                                          f"Global Admin first.")
            return

        async def remove(clicked: discord.Interaction):
            await self._change(clicked, self.grants_of.REMOVE, lambda: self.grants_of.remove(self.target_id),
                               "removed.")

        await ui_v2.ConfirmPage(
            "Remove Access", f"{self.grants_of.mention(self.target_id)} will no longer be {TIER_NAMES[self.saved_tier]}.",
            "Remove", remove, self.refresh, user_id=self.original_user_id).display(interaction)

    async def _transfer(self, interaction: discord.Interaction):
        await TransferView(self).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent_menu.refresh(interaction)


class TransferView(PermissionScreen):
    """The owner picks the Global Admin who becomes the next owner."""

    def __init__(self, parent: GrantView):
        super().__init__(parent.cog, parent.original_user_id)
        self.parent_menu = parent
        admins = parent.parent_menu
        self.candidates = {g["id"]: admins.names[g["id"]] for g in admins.grants if g["tier"] == TIER_GLOBAL}
        self.page = 0
        self._build()

    def _build(self):
        options = [discord.SelectOption(label=name[:100], value=str(user_id), description=f"ID {user_id}")
                   for user_id, name in self.candidates.items()]
        self.show(ui_v2.header(theme.crownIcon, "Transfer Ownership"),
                  ui_v2.text("You stay a Global Admin." if options else
                             "There's no other Global Admin yet. Make someone a Global Admin first."),
                  *ui_v2.paged_select("Pick the new owner", options, self._on_pick, self.page, self._on_page,
                                      empty="No other Global Admins"),
                  ui_v2.separator(), ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _on_pick(self, interaction: discord.Interaction):
        target_id = int(interaction.data["values"][0])
        name = self.candidates[target_id]

        async def transfer(clicked: discord.Interaction):
            before = PermissionManager.describe_state(target_id)
            try:
                PermissionManager.transfer_owner(clicked.user.id, target_id)
            except ValueError as e:
                await ui_v2.tell(clicked, f"{theme.deniedIcon} {e}")
                return
            PermissionManager.log_change(clicked.user.id, "transfer_owner", target_id, before,
                                         PermissionManager.describe_state(target_id))
            await self.parent_menu.parent_menu.refresh(clicked, f"{theme.crownIcon} **{name}** is the Bot Owner now.")

        await ui_v2.ConfirmPage("Transfer Ownership", f"<@{target_id}> becomes the Bot Owner. Only they can transfer it "
                                f"back. You stay a Global Admin.", "Transfer", transfer, self.refresh,
                                user_id=self.original_user_id, icon=theme.crownIcon).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent_menu.refresh(interaction)


def _audit_state(state: str | None) -> str:
    """Older versions of the bot wrote 'tier=Alliance, alliances=[1, 2]'."""
    if not state or not state.startswith("tier="):
        return state or "Nothing"
    tier, _, alliances = state.removeprefix("tier=").partition(", alliances=")
    count = len([aid for aid in alliances.strip("[] ").split(",") if aid.strip()])
    name = {"Owner": "Bot Owner"}.get(tier.strip(), f"{tier.strip()} Admin")
    return name + (f" ({count_text(count, 'alliance')})" if count else "")


class AuditLogView(PermissionScreen):
    """Every permission change, newest first. A private message, so there's no way back to add."""

    PER_PAGE = 10

    def __init__(self, cog, user_id: int):
        super().__init__(cog, user_id)
        self.page = 0
        self._build()

    def _build(self):
        rows, total = PermissionManager.get_audit_log_page(offset=self.page * self.PER_PAGE, limit=self.PER_PAGE)
        self.show(ui_v2.header(theme.documentIcon, "Permission Audit Log"),
                  ui_v2.text("\n\n".join(map(self._entry, rows)) or "No permission has been changed yet."),
                  *ui_v2.pager(self.page, max(1, -(-total // self.PER_PAGE)), self._prev, self._next))

    @staticmethod
    def _entry(row: dict) -> str:
        icon, verb = {
            "add_admin": (theme.addIcon, "added"), "role_add": (theme.addIcon, "added"),
            "set_tier": (theme.editListIcon, "changed"), "role_set_tier": (theme.editListIcon, "changed"),
            "remove_admin": (theme.trashIcon, "removed"), "role_remove": (theme.trashIcon, "removed"),
            "transfer_owner": (theme.crownIcon, "transferred ownership to"),
        }.get(row["action"], (theme.infoIcon, "changed"))
        try:
            when = f"<t:{int(datetime.fromisoformat(row['timestamp']).timestamp())}:R>"
        except ValueError:
            when = row["timestamp"]
        target = f"<@{'&' * row['action'].startswith('role_')}{row['target_id']}>"
        before, after = _audit_state(row["before_state"]), _audit_state(row["after_state"])
        return f"{icon} <@{row['actor_id']}> {verb} {target} {when}\n-# {before} → {after}"

    async def _prev(self, interaction: discord.Interaction):
        self.page -= 1
        self._build()
        await self.display(interaction)

    async def _next(self, interaction: discord.Interaction):
        self.page += 1
        self._build()
        await self.display(interaction)
