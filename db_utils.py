import os
import logging
import json
import time
import requests
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import func, and_ , select, BIGINT, create_engine, Column, update, Integer, cast, String, MetaData, DateTime, Float, Text, DECIMAL, TIMESTAMP, text
from sqlalchemy.orm import Session, declarative_base
from df_database_models.db_conn import get_rds_db_session, get_aumine_db_session
from df_database_models.secrets_manager import get_secret
from datetime import datetime
import pandas as pd
from sqlalchemy import func
import uuid
from df_database_models.models import Agency, Customer, Agency_Contact, Policy, Source_System, Line_Item, Invoice, Payment, Transaction, broker_portal_error_log
from df_database_models.models import *


def generate_uuid(identifier,source_system=None):
    # Choose a namespace UUID (e.g., a randomly generated one for your application)
    # You could also use a predefined namespace if applicable
    if source_system:
        key = f"{identifier}:{source_system}"
    else:
        key = f"{identifier}"
    namespace_uuid = uuid.NAMESPACE_URL 

    # Generate a Version 5 UUID using the namespace and policy number
    identifier_uuid = uuid.uuid5(namespace_uuid, key)
    return str(identifier_uuid)

def latest_policy_version(event=None,entity=None, df_policy_id=None):
    if entity == Policy_Number_Version:
        if df_policy_id:
            subqry = event.query(func.max(cast(func.substr(Policy_Number_Version.policy_version_number,2),Integer))).filter(Policy_Number_Version.df_policy_id == df_policy_id and Policy_Number_Version.policy_number.isnot(None)).scalar_subquery()
            result = event.query(Policy_Number_Version).filter(cast(func.substr(Policy_Number_Version.policy_version_number,2),Integer) == subqry)
            return result
        
def latest_transaction_id(event=None,df_policy_id=None):
    
    if df_policy_id:
        is_latest_stmt = select(func.max(Transaction.source_transaction_id)).where(and_(Transaction.effective_date <= func.current_date(),
                                                                                    Transaction.df_policy_id == df_policy_id,
                                                                                    Transaction.source_transaction_id.isnot(None)))
        is_latest = event.execute(is_latest_stmt).scalar()

        is_future_stmt = select(func.max(Transaction.source_transaction_id)).where(and_(Transaction.effective_date > func.current_date(),
                                                                                    Transaction.df_policy_id == df_policy_id,
                                                                                    Transaction.source_transaction_id.isnot(None)))
        is_future = event.execute(is_future_stmt).scalar()

        return is_latest,is_future
            
def policy_version_increment(version_str):
    if version_str is None:
        version_str = 'v'
    else:
        prefix = ''.join(filter(str.isalpha, version_str)) 
        version_no = ''.join(filter(str.isdigit, version_str))
        if version_no:
            incr_version_no = int(version_no) +1
            return f"{prefix}{incr_version_no}"
    return f"{version_str}1"

def query_update_dict(dict, obj):
    d = {}
    for column in obj.__table__.columns:
        if column.name not in ['modified_date']:
            if column.name in dict:
                d[column.name] = dict[column.name]
            else:
                d[column.name] = getattr(obj, column.name)
    return d

def convert_timestamps(obj, fmt="%Y-%m-%d %H:%M:%S"):
    """
    Recursively convert all pandas.Timestamp objects in a structure (dict, list, etc.) to strings.
    """
    if isinstance(obj, dict):
        return {k: convert_timestamps(v, fmt) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_timestamps(i, fmt) for i in obj]
    elif isinstance(obj, pd.Timestamp):
        return obj.strftime(fmt)
    else:
        return obj

# calling stored procedure to update policy data
def call_sp(sqs_policy_update_url,sqs_producer_access_key,source_transaction_id):    
    url = sqs_policy_update_url
    payload = json.dumps({
        "source_transaction_id": source_transaction_id
    })
    headers = {
        'X-ApiAccessKey': sqs_producer_access_key,
        'Content-Type': 'application/json'
    }
    response = requests.request("POST", url, headers=headers, data=payload)

    return response.status_code
  
def check_lower_filter(model, column_name, value):
    column_attr = getattr(model, column_name, None)  
    if  isinstance(column_attr.type, String):
        return func.lower(column_attr) == str(value).lower()
    else:
        return column_attr == value

def get_record(session, **kwargs):
    model = kwargs.get("model")
    column_name = kwargs.get("column_name")
    value = kwargs.get("value")
    df_source_system_id = kwargs.get("df_source_system_id")

    sql = session.query(model)
    if model and value is not None:
        #column_object = getattr(model, column_name)        
        if df_source_system_id:
            source_system_object = getattr(model, 'df_source_system_id')
            sql = sql.filter(check_lower_filter(model, column_name, value) and source_system_object == df_source_system_id)
        else:
            sql = sql.filter(check_lower_filter(model, column_name, value))
    else:
        sql=None
        
    return sql