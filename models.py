import os
import logging
import json
import time
import requests
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import BIGINT, create_engine, Column, Integer, String, MetaData, DateTime, Float, Text, DECIMAL, TIMESTAMP, ForeignKey, CHAR, Boolean, Index
from sqlalchemy.orm import Session, declarative_base, relationship
from sqlalchemy.orm import sessionmaker
from df_database_models.secrets_manager import get_secret
from datetime import datetime
import pandas as pd
from sqlalchemy import func
from sqlalchemy.schema import FetchedValue

logger = logging.getLogger()
logger.setLevel(logging.INFO)

Base = declarative_base()

class todictclass:
    def from_dict(cls, d):
        du = {}
        for c in cls.__table__.columns:
            if c.name not in ['created_date', 'modified_date']:
                du[c.name] = d[c.name] if c.name in d else getattr(cls, c.name)
        return cls(**du)   

class Additional_Insured(Base, todictclass):
    __tablename__ = 'additional_insured'

    df_additional_insured_id = Column(CHAR(36), primary_key=True)
    df_policy_id = Column(CHAR(36), ForeignKey('policy.df_policy_id'))
    df_quote_id = Column(CHAR(36), ForeignKey('quote.df_quote_id'))
    df_customer_id = Column(CHAR(36), ForeignKey('customer.df_customer_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    policy = relationship('Policy')
    quote = relationship('Quote')
    customer = relationship('Customer')

class Additional_Interest(Base, todictclass):
    __tablename__ = 'additional_interest'

    df_additional_interest_id = Column(CHAR(36), primary_key=True)
    source_additional_interest_type = Column(String(128))
    name = Column(String(256))
    dba_name = Column(String(256))
    industry = Column(String(128))
    naics_code = Column(String(10))
    sic_code = Column(String(10))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    source_system = relationship('Source_System')

class Additional_Interest_Type(Base, todictclass):
    __tablename__ = 'additional_interest_type'

    df_additional_interest_type_id = Column(Integer, primary_key=True, autoincrement=True)
    additional_interest_type = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Additional_Interest_Xref(Base, todictclass):
    __tablename__ = 'additional_interest_xref'

    df_additional_interest_xref_id = Column(CHAR(36), primary_key=True)
    df_policy_id = Column(CHAR(36), ForeignKey('policy.df_policy_id'))
    df_quote_id = Column(CHAR(36), ForeignKey('quote.df_quote_id'))
    df_additional_interest_id = Column(CHAR(36), ForeignKey('additional_interest.df_additional_interest_id'), nullable=False)
    df_additional_interest_type_id = Column(Integer, ForeignKey('additional_interest_type.df_additional_interest_type_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    policy = relationship('Policy')
    quote = relationship('Quote')
    additional_interest = relationship('Additional_Interest')
    additional_interest_type = relationship('Additional_Interest_Type')

class Agency(Base, todictclass):
    __tablename__ = 'agency'

    df_agency_id = Column(CHAR(36), primary_key=True)
    source_agency_id = Column(String(128))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    mdm_agency_id = Column(CHAR(36))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    source_system = relationship('Source_System')

class Agency_Contact(Base, todictclass):
    __tablename__ = 'agency_contact'

    df_agency_contact_id = Column(CHAR(36), primary_key=True)
    source_agency_contact_id = Column(String(128))
    df_agency_id = Column(CHAR(36), ForeignKey('agency.df_agency_id'), nullable=False)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    mdm_agency_contact_id = Column(CHAR(36))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    agency = relationship('Agency')
    source_system = relationship('Source_System')

class Carrier(Base, todictclass):
    __tablename__ = 'carrier'

    df_carrier_id = Column(CHAR(36), primary_key=True)
    source_carrier_id = Column(String(128))
    carrier_name = Column(String(256))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    source_system = relationship('Source_System')

class Coverage_Carrier_Allocation(Base, todictclass):
    __tablename__ = 'coverage_carrier_allocation'

    df_coverage_carrier_allocation_id = Column(CHAR(36), primary_key=True)
    df_carrier_id = Column(CHAR(36), ForeignKey('carrier.df_carrier_id'))
    df_transaction_coverage_id = Column(CHAR(36), ForeignKey('transaction_coverage.df_transaction_coverage_id'))
    participant_percentage = Column(DECIMAL(5, 2))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    carrier = relationship('Carrier')
    transaction_coverage = relationship('Transaction_Coverage')

class Customer(Base, todictclass):
    __tablename__ = 'customer'

    df_customer_id = Column(CHAR(36), primary_key=True)
    source_customer_id = Column(String(128))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    mdm_customer_id = Column(CHAR(36))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    source_system = relationship('Source_System')

class Customer_Contact(Base, todictclass):
    __tablename__ = 'customer_contact'

    df_customer_contact_id = Column(CHAR(36), primary_key=True)
    source_customer_contact_id = Column(String(128))
    df_customer_id = Column(CHAR(36), ForeignKey('customer.df_customer_id'))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    mdm_customer_contact_id = Column(CHAR(36))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    customer = relationship('Customer')
    source_system = relationship('Source_System')

class Invoice(Base, todictclass):
    __tablename__ = 'invoice'

    df_invoice_id = Column(CHAR(36), primary_key=True)
    source_invoice_id = Column(String(64))
    invoice_number = Column(String(64))
    df_transaction_id = Column(CHAR(36), ForeignKey('transaction.df_transaction_id'))
    order_date = Column(DateTime)
    total_amount_due = Column(DECIMAL(18, 5))
    due_date = Column(DateTime)
    df_invoice_status_id = Column(Integer, ForeignKey('invoice_status.df_invoice_status_id'), nullable=False)
    source_invoice_status = Column(String(64))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    transaction = relationship('Transaction')
    invoice_status = relationship('Invoice_Status')
    source_system = relationship('Source_System')

class Invoice_Status(Base, todictclass):
    __tablename__ = 'invoice_status'

    df_invoice_status_id = Column(Integer, primary_key=True, autoincrement=True)
    invoice_status = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Line_Item(Base, todictclass):
    __tablename__ = 'line_item'

    df_line_item_id = Column(CHAR(36), primary_key=True)
    df_invoice_id = Column(CHAR(36), ForeignKey('invoice.df_invoice_id'))
    df_line_item_type_id = Column(Integer, ForeignKey('line_item_type.df_line_item_type_id'))
    source_line_item_type = Column(String(64))
    description = Column(String(256))
    amount = Column(DECIMAL(18, 5))
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    invoice = relationship('Invoice')
    line_item_type = relationship('Line_Item_Type')
    source_system = relationship('Source_System')

class Line_Item_Type(Base, todictclass):
    __tablename__ = 'line_item_type'

    df_line_item_type_id = Column(Integer, primary_key=True, autoincrement=True)
    line_item_type = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Payment(Base, todictclass):
    __tablename__ = 'payment'

    df_payment_id = Column(CHAR(36), primary_key=True)
    df_invoice_id = Column(CHAR(36), ForeignKey('invoice.df_invoice_id'))
    df_payment_type_id = Column(Integer, ForeignKey('payment_type.df_payment_type_id'))
    df_payment_status_id = Column(Integer, ForeignKey('payment_status.df_payment_status_id'), nullable=False)
    source_payment_status = Column(String(32))
    payment_amount = Column(DECIMAL(18, 5))
    payment_date = Column(DateTime)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    invoice = relationship('Invoice')
    payment_type = relationship('Payment_Type')
    payment_status = relationship('Payment_Status')
    source_system = relationship('Source_System')

class Payment_Status(Base, todictclass):
    __tablename__ = 'payment_status'

    df_payment_status_id = Column(Integer, primary_key=True, autoincrement=True)
    payment_status = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Payment_Type(Base, todictclass):
    __tablename__ = 'payment_type'

    df_payment_type_id = Column(Integer, primary_key=True, autoincrement=True)
    payment_type = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Policy(Base, todictclass):
    __tablename__ = 'policy'

    df_policy_id = Column(CHAR(36), primary_key=True)
    policy_number = Column(String(128))
    df_policy_status_id = Column(Integer, ForeignKey('policy_status.df_policy_status_id'), nullable=False)
    source_policy_status = Column(String(64))
    product_id = Column(CHAR(36), nullable=False)
    df_agency_id = Column(CHAR(36), ForeignKey('agency.df_agency_id'))
    df_agency_contact_id = Column(CHAR(36), ForeignKey('agency_contact.df_agency_contact_id'))
    df_customer_id = Column(CHAR(36), ForeignKey('customer.df_customer_id'), nullable=False)
    policy_issue_date = Column(DateTime)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    policy_status = relationship('Policy_Status')
    agency = relationship('Agency')
    agency_contact = relationship('Agency_Contact')
    customer = relationship('Customer')
    source_system = relationship('Source_System')

class Policy_Number_Version(Base, todictclass):
    __tablename__ = 'policy_number_version'

    df_policy_number_version_id = Column(CHAR(36), primary_key=True)
    policy_number = Column(String(128), nullable=False)
    df_policy_id = Column(CHAR(36), ForeignKey('policy.df_policy_id'), nullable=False)
    policy_version_number = Column(String(6))
    policy_effective_date = Column(DateTime)
    policy_expiration_date = Column(DateTime)
    is_surplus_lines = Column(Boolean)
    is_latest = Column(Boolean)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    policy = relationship('Policy')

class Policy_Status(Base, todictclass):
    __tablename__ = 'policy_status'

    df_policy_status_id = Column(Integer, primary_key=True, autoincrement=True)
    policy_status = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Product(Base, todictclass):
    __tablename__ = 'product'

    product_id = Column(CHAR(36), primary_key=True)
    business_unit = Column(String(128))
    business_segment = Column(String(128))
    business_subsegment = Column(String(100))
    program_name = Column(String(128))
    product_name = Column(String(128))

class Quote(Base, todictclass):
    __tablename__ = 'quote'

    df_quote_id = Column(CHAR(36), primary_key=True)
    source_quote_id = Column(String(128))
    quote_number = Column(String(128))
    df_submission_id = Column(CHAR(36), ForeignKey('submission.df_submission_id'), nullable=False)
    received_date = Column(DateTime)
    effective_date = Column(DateTime)
    expiration_date = Column(DateTime)
    df_quote_status_id = Column(Integer, ForeignKey('quote_status.df_quote_status_id'), nullable=False)
    source_quote_status = Column(String(64))
    df_quote_type_id = Column(Integer, ForeignKey('quote_type.df_quote_type_id'), nullable=False)
    source_quote_type = Column(String(64))
    admin_override_rule = Column(Boolean)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    submission = relationship('Submission')
    quote_status = relationship('Quote_Status')
    quote_type = relationship('Quote_Type')
    source_system = relationship('Source_System')

class Quote_Premium(Base, todictclass):
    __tablename__ = 'quote_premium'

    df_quote_premium_id = Column(CHAR(36), primary_key=True)
    df_quote_id = Column(CHAR(36), ForeignKey('quote.df_quote_id'), nullable=False)
    df_line_item_id = Column(CHAR(36), ForeignKey('line_item.df_line_item_id'))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    quote = relationship('Quote')
    line_item = relationship('Line_Item')

class Quote_Status(Base, todictclass):
    __tablename__ = 'quote_status'

    df_quote_status_id = Column(Integer, primary_key=True, autoincrement=True)
    quote_status = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Quote_Type(Base, todictclass):
    __tablename__ = 'quote_type'

    df_quote_type_id = Column(Integer, primary_key=True, autoincrement=True)
    quote_type = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Source_System(Base, todictclass):
    __tablename__ = 'source_system'

    df_source_system_id = Column(Integer, primary_key=True, autoincrement=True)
    source_system = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Submission(Base, todictclass):
    __tablename__ = 'submission'

    df_submission_id = Column(CHAR(36), primary_key=True)
    source_submission_id = Column(String(128))
    submission_number = Column(String(128))
    df_submission_status_id = Column(Integer, ForeignKey('submission_status.df_submission_status_id'), nullable=False)
    source_submission_status = Column(String(32))
    df_submission_type_id = Column(Integer, ForeignKey('submission_type.df_submission_type_id'), nullable=False)
    source_submission_type = Column(String(128))
    df_customer_id = Column(CHAR(36), ForeignKey('customer.df_customer_id'))
    product_id = Column(CHAR(36))
    df_agency_id = Column(CHAR(36), ForeignKey('agency.df_agency_id'))
    df_agency_contact_id = Column(CHAR(36), ForeignKey('agency_contact.df_agency_contact_id'))
    submission_email = Column(String(256))
    application_received_date = Column(DateTime)
    effective_date = Column(DateTime)
    expiration_date = Column(DateTime)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    submission_status = relationship('Submission_Status')
    submission_type = relationship('Submission_Type')
    customer = relationship('Customer')
    agency = relationship('Agency')
    agency_contact = relationship('Agency_Contact')
    source_system = relationship('Source_System')

class Submission_Status(Base, todictclass):
    __tablename__ = 'submission_status'

    df_submission_status_id = Column(Integer, primary_key=True, autoincrement=True)
    submission_status = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Submission_Type(Base, todictclass):
    __tablename__ = 'submission_type'

    df_submission_type_id = Column(Integer, primary_key=True, autoincrement=True)
    submission_type = Column(String(128))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

class Transaction(Base, todictclass):
    __tablename__ = 'transaction'

    df_transaction_id = Column(CHAR(36), primary_key=True)
    source_transaction_id = Column(String(128))
    df_transaction_type_id = Column(Integer, ForeignKey('transaction_type.df_transaction_type_id'), nullable=False)
    source_transaction_type = Column(String(64))
    df_submission_id = Column(CHAR(36), ForeignKey('submission.df_submission_id'))
    df_policy_id = Column(CHAR(36), ForeignKey('policy.df_policy_id'))
    df_underwriter_id = Column(CHAR(36), ForeignKey('underwriter.df_underwriter_id'))
    transaction_date = Column(DateTime)
    effective_date = Column(DateTime)
    expiration_date = Column(DateTime)
    sequence_id = Column(String(2))
    is_latest_transaction = Column(Boolean)
    is_future_transaction = Column(Boolean)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    transaction_type = relationship('Transaction_Type')
    submission = relationship('Submission')
    policy = relationship('Policy')
    underwriter = relationship('Underwriter')
    source_system = relationship('Source_System')

class Transaction_Coverage(Base, todictclass):
    __tablename__ = 'transaction_coverage'

    df_transaction_coverage_id = Column(CHAR(36), primary_key=True)
    coverage_id = Column(CHAR(36), ForeignKey('ref_data.coverage.coverage_id'), nullable=False)
    df_transaction_id = Column(CHAR(36), ForeignKey('transaction.df_transaction_id'), nullable=False)
    limits = Column(DECIMAL(18, 5))
    deductable = Column(DECIMAL(18, 5))
    per_occurance = Column(DECIMAL(18, 5))
    premium = Column(DECIMAL(18, 5))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    coverage = relationship('Coverage_Ref')
    transaction = relationship('Transaction')

class Transaction_Subcoverage(Base, todictclass):
    __tablename__ = 'transaction_subcoverage'

    df_transaction_subcoverage_id = Column(CHAR(36), primary_key=True)
    subcoverage_id = Column(CHAR(36), ForeignKey('ref_data.subcoverage.subcoverage_id'), nullable=False)
    df_transaction_id = Column(CHAR(36), ForeignKey('transaction.df_transaction_id'), nullable=False)
    limits = Column(DECIMAL(18, 5))
    deductable = Column(DECIMAL(18, 5))
    per_occurance = Column(DECIMAL(18, 5))
    premium = Column(DECIMAL(18, 5))
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    subcoverage = relationship('Subcoverage_Ref')
    transaction = relationship('Transaction')

class Transaction_Type(Base, todictclass):
    __tablename__ = 'transaction_type'

    df_transaction_type_id = Column(Integer, primary_key=True, autoincrement=True)
    transaction_type = Column(String(128))
    created_date = Column(DateTime)
    modified_date = Column(DateTime)

class Underwriter(Base, todictclass):
    __tablename__ = 'underwriter'

    df_underwriter_id = Column(CHAR(36), primary_key=True)
    name = Column(String(256))
    source_underwriter_id = Column(String(128))
    is_primary = Column(Boolean)
    df_source_system_id = Column(Integer, ForeignKey('source_system.df_source_system_id'), nullable=False)
    created_date = Column(DateTime, server_default=FetchedValue())
    modified_date = Column(DateTime, server_default=FetchedValue(), server_onupdate=FetchedValue())

    source_system = relationship('Source_System')

class broker_portal_error_log(Base, todictclass):
    __tablename__ = "broker_portal_error_log"
    log_id = Column(BIGINT, autoincrement=True, primary_key=True)
    transaction_id = Column(String)
    source_policy_id = Column(String)
    policy_id = Column(String)
    error_message = Column(String)


#ref_data models

class Coverage_Ref(Base, todictclass):
    __tablename__ = 'coverage'
    __table_args__ = {'schema': 'ref_data'}

    coverage_id = Column(CHAR(36), primary_key=True)
    coverage_name = Column(String(128))
    coverage_code = Column(String(64))
    naics_code = Column(String(10))

class Subcoverage_Ref(Base, todictclass):
    __tablename__ = 'subcoverage'
    __table_args__ = {'schema': 'ref_data'}

    subcoverage_id = Column(CHAR(36), primary_key=True)
    subcoverage_name = Column(String(128))
    subcoverage_code = Column(String(64))
    naics_code = Column(String(10))

class Product_Ref(Base, todictclass):
    __tablename__ = 'product'
    __table_args__ = {'schema': 'ref_data'}

    product_id = Column(String(255), primary_key=True)
    business_unit = Column(String(255))
    business_segment = Column(String(255))
    business_subsegment = Column(String(255))
    program_name = Column(String(255))
    product_name = Column(String(255))

class Product_Content_Management_Ref(Base, todictclass):
    __tablename__ = 'product_content_management'
    __table_args__ = {'schema': 'ref_data'}

    product_content_management_id = Column(String(36), primary_key=True)
    product_id = Column(String(255), ForeignKey('ref_data.product.product_id'), nullable=False)
    billing_type = Column(String(255))

    product = relationship('Product_Ref')

class Product_Coverage_Ref(Base, todictclass):
    __tablename__ = 'product_coverage'
    __table_args__ = {'schema': 'ref_data'}

    product_coverage_id = Column(CHAR(36), primary_key=True)
    product_id = Column(String(60))
    coverage_id = Column(CHAR(36), ForeignKey('ref_data.coverage.coverage_id'), nullable=False)
    is_mandatory = Column(Boolean)

    coverage = relationship('Coverage_Ref')

class Product_Coverage_Subcoverage_Ref(Base, todictclass):
    __tablename__ = 'product_coverage_subcoverage'
    __table_args__ = {'schema': 'ref_data'}

    product_coverage_subcoverage_id = Column(Integer, primary_key=True, autoincrement=True)
    product_id = Column(String(60))
    coverage_id = Column(CHAR(36), ForeignKey('ref_data.coverage.coverage_id'), nullable=False)
    subcoverage_id = Column(CHAR(36), ForeignKey('ref_data.subcoverage.subcoverage_id'), nullable=False)
    is_mandatory = Column(Boolean)

    coverage = relationship('Coverage_Ref')
    subcoverage = relationship('Subcoverage_Ref')
