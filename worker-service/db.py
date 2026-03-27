from sqlalchemy import create_engine, Column, String, Float
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = "mysql+pymysql://root:root@mysql:3306/salesdb"

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)

Base = declarative_base()

class Sale(Base):
    __tablename__ = "sales"

    order_id = Column(String(50), primary_key=True)
    user_id = Column(String(50))
    amount = Column(Float)

def init_db():
    Base.metadata.create_all(bind=engine)