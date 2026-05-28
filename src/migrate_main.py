from alembic import command
from alembic.config import Config


def main() -> int:
    config = Config("alembic.ini")
    command.upgrade(config, "head")
    return 0
