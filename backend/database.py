import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, declarative_base

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL is not configured")

if DATABASE_URL.startswith("postgresql://"):
    clean_url = "postgresql+pg8000://" + DATABASE_URL[len("postgresql://"):].split("?")[0]

else:
    clean_url = DATABASE_URL.split("?")[0]

engine = create_engine(
    clean_url,
    connect_args={"ssl_context": True},
    pool_pre_ping=True
)

SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)

Base = declarative_base()
# with engine.connect() as conn:
#     result = conn.execute(text("SELECT 1"))
#     print(result.scalar())

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()