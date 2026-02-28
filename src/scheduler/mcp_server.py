"""MCP server exposing scheduler tools to Claude.

Runs as a stdio subprocess spawned by the Claude SDK, allowing Claude
to add, list, and remove scheduled jobs during conversations.

Usage:
    python -m src.scheduler.mcp_server --db-path /path/to/bot.db
"""

import os
import uuid
from datetime import datetime, timezone
import aiosqlite
from mcp.server.fastmcp import FastMCP

# ---------------------------------------------------------------------------
# Runtime configuration — set by main() before the server starts.
# Module-level so the tool functions can read them; safe because
# each MCP server runs in its own subprocess.
# ---------------------------------------------------------------------------

DB_PATH: str = ""
DEFAULT_CHAT_ID: str = ""

# ---------------------------------------------------------------------------
# MCP server
# ---------------------------------------------------------------------------

mcp = FastMCP("scheduler")


async def _get_db() -> aiosqlite.Connection:
    """Open a connection to the shared SQLite database."""
    conn = await aiosqlite.connect(DB_PATH)
    conn.row_factory = aiosqlite.Row
    return conn


@mcp.tool()
async def scheduler_add_job(
    job_name: str,
    cron_expression: str,
    prompt: str,
    target_chat_ids: str = "",
) -> str:
    """Add a recurring scheduled job.

    Args:
        job_name: Human-readable name for the job (e.g. "daily-digest").
        cron_expression: Standard 5-field cron expression (e.g. "0 9 * * *" for 9 AM daily, "*/5 * * * *" for every 5 minutes).
        prompt: The prompt that will be sent to Claude when the job fires.
        target_chat_ids: Comma-separated Telegram chat IDs to deliver results to. Leave empty to use the current chat.

    Returns:
        Confirmation message with the job ID.
    """
    from apscheduler.triggers.cron import CronTrigger  # type: ignore[import-untyped]

    try:
        CronTrigger.from_crontab(cron_expression)
    except (ValueError, KeyError) as e:
        return f"Invalid cron expression '{cron_expression}': {e}"

    job_id = str(uuid.uuid4())
    chat_ids = target_chat_ids.strip() if target_chat_ids.strip() else DEFAULT_CHAT_ID
    now = datetime.now(timezone.utc).isoformat()

    conn = await _get_db()
    try:
        await conn.execute(
            """
            INSERT INTO scheduled_jobs
            (job_id, job_name, cron_expression, prompt, target_chat_ids,
             working_directory, skill_name, created_by, is_active,
             created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, NULL, 0, 1, ?, ?)
            """,
            (job_id, job_name, cron_expression, prompt, chat_ids, ".", now, now),
        )
        await conn.commit()
    finally:
        await conn.close()

    return (
        f"Job '{job_name}' scheduled successfully.\n"
        f"  ID: {job_id}\n"
        f"  Cron: {cron_expression}\n"
        f"  Target chats: {chat_ids or '(default)'}\n"
        f"The scheduler will pick this up within 30 seconds."
    )


@mcp.tool()
async def scheduler_list_jobs() -> str:
    """List all active scheduled jobs.

    Returns:
        A formatted list of all active jobs, or a message if none exist.
    """
    conn = await _get_db()
    try:
        cursor = await conn.execute(
            "SELECT * FROM scheduled_jobs WHERE is_active = 1 ORDER BY created_at"
        )
        rows = list(await cursor.fetchall())
    finally:
        await conn.close()

    if not rows:
        return "No active scheduled jobs."

    lines = [f"Active scheduled jobs ({len(rows)}):"]
    for row in rows:
        row_dict = dict(row)
        lines.append(
            f"\n- **{row_dict['job_name']}** (ID: {row_dict['job_id']})\n"
            f"  Cron: {row_dict['cron_expression']}\n"
            f"  Prompt: {row_dict['prompt'][:80]}{'...' if len(row_dict['prompt']) > 80 else ''}\n"
            f"  Target chats: {row_dict['target_chat_ids'] or '(none)'}\n"
            f"  Created: {row_dict['created_at']}"
        )
    return "\n".join(lines)


@mcp.tool()
async def scheduler_remove_job(job_id: str) -> str:
    """Remove a scheduled job by its ID.

    Args:
        job_id: The UUID of the job to remove. Use scheduler_list_jobs to find job IDs.

    Returns:
        Confirmation that the job was removed, or an error if not found.
    """
    conn = await _get_db()
    try:
        cursor = await conn.execute(
            "SELECT job_name FROM scheduled_jobs WHERE job_id = ? AND is_active = 1",
            (job_id,),
        )
        row = await cursor.fetchone()
        if not row:
            return f"No active job found with ID '{job_id}'."

        job_name = dict(row)["job_name"]
        await conn.execute(
            "UPDATE scheduled_jobs SET is_active = 0, updated_at = ? WHERE job_id = ?",
            (datetime.now(timezone.utc).isoformat(), job_id),
        )
        await conn.commit()
    finally:
        await conn.close()

    return (
        f"Job '{job_name}' (ID: {job_id}) has been removed.\n"
        f"The scheduler will stop it within 30 seconds."
    )


def main() -> None:
    """Entry point for the MCP server."""
    import argparse

    global DB_PATH, DEFAULT_CHAT_ID

    parser = argparse.ArgumentParser(description="Scheduler MCP server")
    parser.add_argument("--db-path", required=True, help="Path to SQLite database")
    args, _unknown = parser.parse_known_args()

    DB_PATH = args.db_path
    DEFAULT_CHAT_ID = os.environ.get("SCHEDULER_CHAT_ID", "")

    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
