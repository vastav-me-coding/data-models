import os
import logging
import json
from sqlalchemy.orm import sessionmaker
from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from df_database_models.secrets_manager import get_secret
from sqlalchemy import func

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def get_rds_db_session(rds_secret_name, rds_region_name, rds_host_nm, rds_db_nm):
    rds_db_secret = json.loads(get_secret(
         secret_name=rds_secret_name, region_name=rds_region_name))
    rds_host = rds_host_nm
    rds_db_name = rds_db_nm
    df_rds_conn_str = f"mysql+pymysql://{rds_db_secret['username']}:{rds_db_secret['password']}@{rds_host}/{rds_db_name}"
    engine = create_engine(df_rds_conn_str)
    SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
    return SessionLocal()

#meta = MetaData(engine)

def get_aumine_db_session(aumine_secret_name, aumine_region_name):
   aumine_db_secret = json.loads(get_secret(
         secret_name=aumine_secret_name, region_name=aumine_region_name))
   aumine_conn_str = f"mssql+pyodbc://{aumine_db_secret['username']}:{aumine_db_secret['password']}@{aumine_db_secret['host']}:{aumine_db_secret['port']}/{aumine_db_secret['db_name']}?driver={aumine_db_secret['driver_name']}"
   return create_engine(aumine_conn_str)
