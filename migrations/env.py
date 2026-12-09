import asyncio

from alembic import context

from durableflow.db import create_engine


def apply_migrations(connection):
    context.configure(connection=connection)
    with context.begin_transaction():
        context.run_migrations()


async def migrate():
    engine = create_engine()
    try:
        async with engine.connect() as connection:
            await connection.run_sync(apply_migrations)
    finally:
        await engine.dispose()


asyncio.run(migrate())
