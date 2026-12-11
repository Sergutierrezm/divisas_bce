import os
from dotenv import load_dotenv
from sqlalchemy import create_engine


def obtener_motor_bd():
    """Lee el archivo .env y crea el motor de conexión a PostgreSQL."""
    load_dotenv()
    cadena = (
        f"postgresql+psycopg2://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}"
        f"@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
    )
    return create_engine(cadena)