"""
Notification templates. Provides reusable event presets for quick setup.
"""
import discord
from discord.ext import commands
import sqlite3
import json
import os
import logging
from typing import Optional, Dict, List

from . import ui_v2
from .alliance_menu import opens
from .notification_editor import embed_blocks, embed_text_form, look_form
from .notification_event_types import (
    EVENT_CONFIG, get_event_icon, get_instance_defaults, get_instance_display_name, get_instance_labels
)
from .notification_fields import PLACEHOLDERS, join_words
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('notification')

DEFAULT_COLOR = "3447003"  # Discord blue


def build_instance_template_name(event_type: str, instance_id: str) -> str:
    """Template row name for a sub-event, e.g. 'SvS - Battle Start'"""
    return f"{event_type} - {get_instance_display_name(event_type, instance_id) or instance_id}"


def build_default_embed_title(config: Dict) -> str:
    """Title format, including the time placeholder when the event has variable times"""
    has_variable_times = (
        config.get("available_times") or
        config.get("time_slots") or
        config.get("instances_per_cycle", 0) > 1
    )
    return "%i %e %n" if has_variable_times else "%i %n"


def build_default_repeat_config(event_name: str, config: Dict) -> str:
    """JSON repeat settings derived from the event's schedule type"""
    schedule_type = config.get("schedule_type")

    if schedule_type == "daily":
        repeat_config = {"type": "interval", "minutes": 1440}
    elif schedule_type == "global_weekly":
        repeat_config = {"type": "fixed_days", "days": [4]}
    elif schedule_type == "global_biweekly":
        if event_name == "Crazy Joe":
            repeat_config = {"type": "custom"}
        else:
            repeat_config = {"type": "interval", "minutes": 20160}
    elif schedule_type in ["global_monthly", "global_4weekly", "global_4weekly_alt"]:
        repeat_config = {"type": "interval", "minutes": 40320}
    else:
        repeat_config = {"type": "custom"}

    return json.dumps(repeat_config)


class NotificationTemplates(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db_path = 'db/beartime.sqlite'
        os.makedirs('db', exist_ok=True)

        self.conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        self.cursor = self.conn.cursor()

        # Enable WAL mode
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.commit()

        self._setup_database()

    def _setup_database(self):
        """Create the templates table, run migrations, then seed and sync default rows"""
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_templates (
                template_id INTEGER PRIMARY KEY AUTOINCREMENT,
                template_name TEXT NOT NULL,
                event_type TEXT,
                description TEXT,
                notification_type INTEGER,
                default_times TEXT,
                embed_title TEXT,
                embed_description TEXT,
                embed_color TEXT,
                embed_image_url TEXT,
                embed_thumbnail_url TEXT,
                repeat_config TEXT,
                is_global INTEGER DEFAULT 1,
                created_by INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        self.conn.commit()

        # Migrate: Add mention_message, footer, and author columns if they don't exist
        self._migrate_add_embed_text_fields()

        # Migrate: Add instance_identifier column for sub-event template rows
        self._migrate_add_instance_identifier()

        # Populate pre-built templates if none exist
        self.cursor.execute("SELECT COUNT(*) FROM notification_templates WHERE is_global = 1")
        if self.cursor.fetchone()[0] == 0:
            self._populate_default_templates()

        # Seed one row per sub-event, including on installs that already have templates
        self._ensure_instance_templates()

        # Always sync non-customized templates with latest defaults from notification_event_types.py
        self._sync_default_templates()

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        try:
            self.conn.close()
        except Exception:
            pass

    def _migrate_add_embed_text_fields(self):
        """Add mention_message, footer, and author columns if they don't exist"""
        self.cursor.execute("PRAGMA table_info(notification_templates)")
        columns = [column[1] for column in self.cursor.fetchall()]

        if 'mention_message' not in columns:
            self.cursor.execute("ALTER TABLE notification_templates ADD COLUMN mention_message TEXT")
            self.cursor.execute("ALTER TABLE notification_templates ADD COLUMN footer TEXT")
            self.cursor.execute("ALTER TABLE notification_templates ADD COLUMN author TEXT")
            self.conn.commit()

    def _migrate_add_instance_identifier(self):
        """Add the instance_identifier column that marks a row as one event's sub-event"""
        self.cursor.execute("PRAGMA table_info(notification_templates)")
        columns = [column[1] for column in self.cursor.fetchall()]

        if 'instance_identifier' not in columns:
            self.cursor.execute("ALTER TABLE notification_templates ADD COLUMN instance_identifier TEXT")
            self.conn.commit()
            logger.info("Added instance_identifier column to notification_templates")
            print("Added instance_identifier column to notification_templates")

    def _ensure_instance_templates(self):
        """Create one editable template row per sub-event, skipping any that already exist"""
        created = 0

        for event_name, config in EVENT_CONFIG.items():
            embed_title = build_default_embed_title(config)
            repeat_config = build_default_repeat_config(event_name, config)

            for instance_id, description in get_instance_defaults(event_name).items():
                self.cursor.execute("""
                    INSERT INTO notification_templates
                    (template_name, event_type, instance_identifier, description, notification_type,
                     embed_title, embed_description, embed_color, embed_image_url,
                     embed_thumbnail_url, repeat_config, is_global, created_by)
                    SELECT ?, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, 1, NULL
                    WHERE NOT EXISTS (
                        SELECT 1 FROM notification_templates
                        WHERE event_type = ? AND instance_identifier = ?
                    )
                """, (
                    build_instance_template_name(event_name, instance_id),
                    event_name,
                    instance_id,
                    config.get("default_notification_type", 1),
                    embed_title,
                    description,
                    "3447003",
                    config.get("image_url", ""),
                    config.get("thumbnail_url", ""),
                    repeat_config,
                    event_name,
                    instance_id
                ))
                created += self.cursor.rowcount

        self.conn.commit()

        if created:
            logger.info(f"Created {created} sub-event notification templates")
            print(f"Created {created} sub-event notification templates")

    def _sync_default_templates(self):
        """Sync non-customized templates with latest values from notification_event_types.py"""
        # First, handle any renamed events (old_name -> new_name)
        renamed_events = {
            "Mercenary Bosses": "Mercenary Prestige",
        }
        for old_name, new_name in renamed_events.items():
            # Update templates table
            self.cursor.execute("""
                UPDATE notification_templates
                SET event_type = ?, template_name = ?
                WHERE event_type = ?
            """, (new_name, new_name, old_name))
            # Also update bear_notifications table
            self.cursor.execute("""
                UPDATE bear_notifications
                SET event_type = ?
                WHERE event_type = ?
            """, (new_name, old_name))

        # Now sync values from EVENT_CONFIG
        for event_name, config in EVENT_CONFIG.items():
            image_url = config.get("image_url", "")
            thumbnail_url = config.get("thumbnail_url", "")
            description = config.get("description", "")
            repeat_config = build_default_repeat_config(event_name, config)

            # Only update templates that haven't been customized (is_global = 1)
            self.cursor.execute("""
                UPDATE notification_templates
                SET embed_image_url = ?, embed_thumbnail_url = ?, embed_description = ?,
                    repeat_config = ?
                WHERE event_type = ? AND is_global = 1 AND instance_identifier IS NULL
            """, (image_url, thumbnail_url, description, repeat_config, event_name))

            # Sub-event rows keep their own default wording
            for instance_id, instance_description in get_instance_defaults(event_name).items():
                self.cursor.execute("""
                    UPDATE notification_templates
                    SET embed_image_url = ?, embed_thumbnail_url = ?, embed_description = ?,
                        repeat_config = ?
                    WHERE event_type = ? AND is_global = 1 AND instance_identifier = ?
                """, (image_url, thumbnail_url, instance_description, repeat_config,
                      event_name, instance_id))

        self.conn.commit()

    def _populate_default_templates(self):
        """Populate database with pre-built templates for all event types"""
        templates = []

        for event_name, config in EVENT_CONFIG.items():
            description = config.get("description", "")
            image_url = config.get("image_url", "")
            thumbnail_url = config.get("thumbnail_url", "")
            notification_type = config.get("default_notification_type", 1)

            templates.append({
                "template_name": event_name,
                "event_type": event_name,
                "description": "",  # Will be generated dynamically when displaying
                "notification_type": notification_type,
                "embed_title": build_default_embed_title(config),
                "embed_description": description,
                "embed_color": DEFAULT_COLOR,
                "embed_image_url": image_url,
                "embed_thumbnail_url": thumbnail_url,
                "repeat_config": build_default_repeat_config(event_name, config),
                "is_global": 1,
                "created_by": None
            })

        # Insert all templates
        for template in templates:
            self.cursor.execute("""
                INSERT INTO notification_templates
                (template_name, event_type, description, notification_type, embed_title,
                 embed_description, embed_color, embed_image_url, embed_thumbnail_url,
                 repeat_config, is_global, created_by)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                template["template_name"],
                template["event_type"],
                template["description"],
                template["notification_type"],
                template["embed_title"],
                template["embed_description"],
                template["embed_color"],
                template["embed_image_url"],
                template["embed_thumbnail_url"],
                template["repeat_config"],
                template["is_global"],
                template["created_by"]
            ))

        self.conn.commit()

    async def check_admin(self, interaction: discord.Interaction) -> bool:
        """Check if user is an admin"""
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have permission to use this command!",
                ephemeral=True
            )
        return is_admin

    def get_template(self, template_id: int) -> Optional[Dict]:
        """Get a template by ID"""
        self.cursor.execute("""
            SELECT template_id, template_name, event_type, description, notification_type,
                   default_times, embed_title, embed_description, embed_color,
                   embed_image_url, embed_thumbnail_url, repeat_config, is_global, created_by,
                   mention_message, footer, author, instance_identifier
            FROM notification_templates
            WHERE template_id = ?
        """, (template_id,))

        row = self.cursor.fetchone()
        if not row:
            return None

        return {
            "template_id": row[0],
            "template_name": row[1],
            "event_type": row[2],
            "description": row[3],
            "notification_type": row[4],
            "default_times": row[5],
            "embed_title": row[6],
            "embed_description": row[7],
            "embed_color": row[8],
            "embed_image_url": row[9],
            "embed_thumbnail_url": row[10],
            "repeat_config": row[11],
            "is_global": row[12],
            "created_by": row[13],
            "mention_message": row[14],
            "footer": row[15],
            "author": row[16],
            "instance_identifier": row[17]
        }

    def get_event_template(self, event_type: str, instance_identifier: Optional[str] = None) -> Optional[Dict]:
        """Get an event's own template row, or the row for one of its sub-events"""
        if instance_identifier:
            self.cursor.execute("""
                SELECT template_id FROM notification_templates
                WHERE event_type = ? AND instance_identifier = ?
            """, (event_type, instance_identifier))
        else:
            self.cursor.execute("""
                SELECT template_id FROM notification_templates
                WHERE event_type = ? AND instance_identifier IS NULL
                ORDER BY template_id ASC
            """, (event_type,))

        row = self.cursor.fetchone()
        return self.get_template(row[0]) if row else None

    def apply_description_to_instances(self, event_type: str, embed_description: str,
                                       user_id: int = None) -> int:
        """Copy one description onto every sub-event template of an event, returning the row count"""
        self.cursor.execute("""
            UPDATE notification_templates
            SET embed_description = ?, is_global = 0, created_by = COALESCE(created_by, ?)
            WHERE event_type = ? AND instance_identifier IS NOT NULL
        """, (embed_description, user_id, event_type))
        updated = self.cursor.rowcount
        self.conn.commit()
        return updated

    def update_template(self, template_id: int, embed_title: str, embed_description: str,
                       embed_image_url: str, embed_thumbnail_url: str, mention_message: str = None,
                       footer: str = None, author: str = None, user_id: int = None, embed_color: int = None):
        """Update a template's embed settings"""
        self.cursor.execute("""
            UPDATE notification_templates
            SET embed_title = ?, embed_description = ?, embed_image_url = ?, embed_thumbnail_url = ?,
                mention_message = ?, footer = ?, author = ?, embed_color = COALESCE(?, embed_color),
                is_global = 0, created_by = COALESCE(created_by, ?)
            WHERE template_id = ?
        """, (embed_title, embed_description, embed_image_url, embed_thumbnail_url,
              mention_message, footer, author, embed_color, user_id, template_id))
        self.conn.commit()

    def reset_template_to_default(self, template_id: int, event_type: str) -> bool:
        """Reset a template to its default values from notification_event_types.py"""
        config = EVENT_CONFIG.get(event_type)

        # If not found, try to find a matching event by partial name match
        if not config:
            for event_name, event_config in EVENT_CONFIG.items():
                if event_type in event_name or event_name in event_type:
                    config = event_config
                    event_type = event_name  # Update to the correct name
                    break

        if not config:
            return False

        existing = self.get_template(template_id)
        instance_id = existing.get("instance_identifier") if existing else None

        if instance_id:
            description = get_instance_defaults(event_type).get(instance_id)
            if description is None:
                return False
            template_name = build_instance_template_name(event_type, instance_id)
        else:
            description = config.get("description", "")
            template_name = event_type

        self.cursor.execute("""
            UPDATE notification_templates
            SET embed_image_url = ?, embed_thumbnail_url = ?, embed_description = ?,
                embed_title = ?, embed_color = ?, mention_message = NULL, footer = NULL, author = NULL,
                is_global = 1, event_type = ?, template_name = ?
            WHERE template_id = ?
        """, (config.get("image_url", ""), config.get("thumbnail_url", ""), description,
              build_default_embed_title(config), DEFAULT_COLOR, event_type, template_name, template_id))
        self.conn.commit()
        return True

    def get_templates_by_event_type(self, event_type: Optional[str] = None) -> List[Dict]:
        """Get all templates, optionally filtered by event type"""
        if event_type:
            self.cursor.execute("""
                SELECT template_id, template_name, event_type, description, notification_type,
                       embed_title, embed_description, is_global, created_by, instance_identifier
                FROM notification_templates
                WHERE event_type = ?
                ORDER BY instance_identifier IS NOT NULL, template_name ASC
            """, (event_type,))
        else:
            self.cursor.execute("""
                SELECT template_id, template_name, event_type, description, notification_type,
                       embed_title, embed_description, is_global, created_by, instance_identifier
                FROM notification_templates
                ORDER BY event_type ASC, instance_identifier IS NOT NULL, template_name ASC
            """)

        results = []
        for row in self.cursor.fetchall():
            results.append({
                "template_id": row[0],
                "template_name": row[1],
                "event_type": row[2],
                "description": row[3],
                "notification_type": row[4],
                "embed_title": row[5],
                "embed_description": row[6],
                "is_global": row[7],
                "created_by": row[8],
                "instance_identifier": row[9]
            })
        return results

    async def show_templates(self, interaction: discord.Interaction):
        if await self.check_admin(interaction):
            await TemplatesView(self, interaction.user.id).display(interaction)


class TemplatesView(ui_v2.MenuLayout):
    """Pick an event to see its default message."""

    def __init__(self, cog: NotificationTemplates, user_id: int, page: int = 0):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.page = page
        self._build()

    def _build(self):
        templates = self.cog.get_templates_by_event_type()
        options = [discord.SelectOption(label=template["template_name"][:100], value=str(template["template_id"]),
                                        emoji=get_event_icon(template["event_type"]),
                                        description=None if template["is_global"] else "Changed by an admin")
                   for template in templates]
        changed = [template["template_name"] for template in templates if not template["is_global"]]
        self.show(
            ui_v2.header(theme.documentIcon, "Event Templates"),
            ui_v2.text("New notifications start with the message of their event. Changing it here leaves the "
                       "notifications you already have as they are."),
            *([ui_v2.text(f"{theme.editListIcon} Changed: {join_words(changed)}")] if changed else []),
            *ui_v2.paged_select("Pick an event", options, self._pick, self.page, self._turn, name="Events"),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", opens(self.cog.bot, "NotificationSystem", "show_notification_menu"),
                                   emoji=theme.backIcon)))

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        await TemplateView(self, int(interaction.data["values"][0])).display(interaction)


class TemplateView(ui_v2.MenuLayout):
    """The default message of one event, or of one part of an event."""

    def __init__(self, parent: TemplatesView, template_id: int):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.cog = parent.cog
        self.original_user_id = parent.original_user_id
        self.template_id = template_id
        self._build()

    def _build(self, notice: str = ""):
        self.template = template = self.cog.get_template(self.template_id)
        self.embed = {
            "title": template["embed_title"], "description": template["embed_description"],
            "color": int(template["embed_color"] or DEFAULT_COLOR), "image_url": template["embed_image_url"],
            "thumbnail_url": template["embed_thumbnail_url"], "footer": template["footer"],
            "author": template["author"], "mention_message": template["mention_message"]}
        parts = [] if template["instance_identifier"] else get_instance_labels(template["event_type"])
        primary = discord.ButtonStyle.primary
        self.show(
            ui_v2.header(get_event_icon(template["event_type"]), template["template_name"]),
            *([ui_v2.text(notice)] if notice else []), ui_v2.separator(),
            *embed_blocks(self.embed), ui_v2.separator(),
            *([ui_v2.setting_row(theme.copyIcon, "Use This Text for Every Part",
                                 f"{join_words(parts)} have a text of their own",
                                 ui_v2.button("Copy", self._copy_to_parts, style=primary)), ui_v2.separator()]
              if parts else []),
            ui_v2.note(f"The bot fills these in: {PLACEHOLDERS}"),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Text", self._text, emoji=theme.editListIcon, style=primary),
                      ui_v2.button("Color and Pictures", self._look, emoji=theme.paletteIcon, style=primary),
                      *([] if template["is_global"] else
                        [ui_v2.button("Reset", self._reset, emoji=theme.refreshIcon, style=discord.ButtonStyle.danger)])),
            color=self.embed["color"])

    async def _refresh_page(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _text(self, interaction: discord.Interaction):
        await interaction.response.send_modal(embed_text_form(self.embed, self._save))

    async def _look(self, interaction: discord.Interaction):
        await interaction.response.send_modal(look_form(self.embed, self._save))

    async def _save(self, interaction: discord.Interaction, changes: dict, warning: str = ""):
        embed = self.embed | changes
        self.cog.update_template(self.template_id, embed["title"], embed["description"], embed["image_url"],
                                 embed["thumbnail_url"], embed["mention_message"], embed["footer"], embed["author"],
                                 interaction.user.id, embed["color"])
        await self._refresh_page(interaction)
        if warning:
            await ui_v2.tell(interaction, warning)

    async def _copy_to_parts(self, interaction: discord.Interaction):
        updated = self.cog.apply_description_to_instances(
            self.template["event_type"], self.template["embed_description"], interaction.user.id)
        await self._refresh_page(interaction, f"{theme.verifiedIcon} {count_text(updated, 'part')} now use this text.")

    async def _reset(self, interaction: discord.Interaction):
        async def confirmed(interaction):
            self.cog.reset_template_to_default(self.template_id, self.template["event_type"])
            await self._refresh_page(interaction, f"{theme.verifiedIcon} Back to the default message.")
        await ui_v2.ConfirmPage("Reset Template?", f"**{self.template['template_name']}** gets its default message back.",
                                "Reset", confirmed, self._refresh_page, user_id=self.original_user_id,
                                icon=theme.refreshIcon).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        self.parent._build()
        await self.parent.display(interaction)


async def setup(bot):
    await bot.add_cog(NotificationTemplates(bot))
