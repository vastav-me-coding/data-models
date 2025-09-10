import os
import logging
import json
import time
import requests
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy import BIGINT, create_engine, Column, Integer, String, MetaData, DateTime, Float, Text, DECIMAL, TIMESTAMP
from sqlalchemy.orm import Session, declarative_base
from df_database_models.db_conn import get_rds_db_session, get_aumine_db_session
from df_database_models.models import Agency, Customer, Agency_Contact, Policy, Source_System, Line_Item, Invoice, Payment, Transaction, broker_portal_error_log
from df_database_models.db_utils import  generate_uuid, convert_timestamps, generate_uuid, query_update_dict
from df_database_models.db_utils import *
from secrets_manager import get_secret
from datetime import datetime
import pandas as pd
from sqlalchemy import func
import asyncio
#from adf_pyutils.clm_wrapper import common_logger, generate_response_log_details


def generic_product_lookup(aumine_conn_str=None,source_system=None,p_id=None):
    # Choose a namespace UUID (e.g., a randomly generated one for your application)
    # You could also use a predefined namespace if applicable
    print("generic aumine lookup function - ", source_system)

    if source_system.lower() == 'aumine_aff':
        df = pd.read_sql(f"""
                select distinct p.policy as source_policy_id, p2.program as program, 
                p2.PROGRAM_NAME as program_name, ppt.policy_type_name as policy_type_name,
                CASE 
                        WHEN p2.program = 20012
                            AND ppt.policy_type_name = 'DO'
                            THEN '27302778-b6d1-4e76-8dbb-ac1efe2a9b75'
                        WHEN p2.program = 20012
                            AND ppt.policy_type_name = 'CRM'
                            THEN '6cfe671f-af20-4d6b-956e-a9410830a2fa'
                        WHEN p2.program = 20012
                            AND ppt.policy_type_name = 'CNAASSOSURU'
                            THEN 'cd8220e1-be00-4865-8c7c-df90510af35f'
                        WHEN p2.program = 20014
                            AND ppt.policy_type_name = 'E&O'
                            THEN '1135da44-5f77-434a-99c3-92977317c49e'
                        WHEN p2.program = 20014
                            AND ppt.policy_type_name = 'BOP'
                            THEN '0b95741a-962d-4a0e-8e90-a37114c7e1b8'
                        WHEN p2.program = 20014
                            AND ppt.policy_type_name = 'CRM'
                            THEN 'e635582e-cd7d-4684-b8fc-fdb994a4b141'
                        WHEN p2.program = 20014
                            AND ppt.policy_type_name = 'CYBER'
                            THEN 'c1f46cac-1624-468d-a2fe-4d4f440f513c'
                        WHEN p2.program = 20016
                            AND ppt.policy_type_name = 'PKG'
                            THEN 'd052cd3d-92c9-44b9-a351-10813cd2b242'
                        WHEN p2.program = 20016
                            AND ppt.policy_type_name = 'AUTO'
                            THEN '07eb1e32-5e94-4b92-958d-7981a5094154'
                        WHEN p2.program = 20016
                            AND ppt.policy_type_name = 'UMB'
                            THEN 'c09b784f-66f1-4dc4-953b-db2a87d03619'
                        WHEN p2.PROGRAM_NAME = 'PL'
                            AND p2.DESCRIPTION = 'Dentist''s Advantage'
                            THEN '5f179c1a-2cca-4c7a-b521-bad6e9a960b8'
                        WHEN ppt.policy_type_name = 'VAP'
                            THEN '4e1e77f3-7df8-48ea-bf6c-f78fb44a689e'
                        WHEN ppt.policy_type_name = 'MUSEUMS'
                            THEN 'ea139d28-f910-4f00-a44e-fc2470981695'
                        WHEN ppt.policy_type_name = 'AUTO'
                            THEN '5f96a7d1-8a4d-45ff-baaa-8def60783faf'
                        WHEN ppt.policy_type_name IN (
                                'PKG'
                                ,'GLPL'
                                )
                            THEN '505ccdef-c2e9-44b3-9779-b1113f7b8be2'
                        WHEN ppt.policy_type_name IN (
                                'PKG'
                                ,'GLPL'
                                )
                            THEN '8b90704a-593e-4016-a3a4-ec781076de42'
                        WHEN ppt.policy_type_name IN (
                                'PKG'
                                ,'GLPL'
                                )
                            THEN 'aaf88335-b934-484d-86ea-6fcd6ca7e416'
                        WHEN ppt.policy_type_name IN (
                                'PROP'
                                ,'PKG'
                                )
                            THEN 'b6ee9a13-0a86-4bef-ba35-4d0c97eb88e6'
                        WHEN ppt.policy_type_name = 'XS'
                            THEN '965522a5-a606-420a-bdef-01b0fd8b924c'
                        WHEN ppt.policy_type_name = 'CYBER'
                            THEN '67a64ac8-feec-4754-b62f-458719440577'
                        WHEN ppt.policy_type_name = 'EVEN'
                            THEN 'c5b6680d-cd1a-4fa2-b369-ba56a02732ab'
                        ELSE NULL
                        END AS product_id
                from 
                AuMine.policy p
                INNER JOIN AuMine.Company C ON C.COMPANY = p.COMPANY
                INNER JOIN Aumine.INVOICE_HEADER IH ON IH.policy = p.policy
                INNER JOIN AuMine.Submission S ON S.SUBMISSION = p.SUBMISSION
                INNER JOIN AuMine.Insured I ON S.insured = I.insured
                INNER JOIN AuMine.PROGRAM_POLICY_TYPE ppt ON p.PROGRAM_POLICY_TYPE = ppt.PROGRAM_POLICY_TYPE
                INNER JOIN AuMine.PROGRAM p2 ON p2.PROGRAM = ppt.PROGRAM
                INNER JOIN AuMine.business_partner bp ON p.CLIENT = bp.BUSINESS_PARTNER
                INNER JOIN AuMine.POLICY_LOCATION pl ON pl.POLICY = p.POLICY
                LEFT JOIN AuMine.BUSINESS_PARTNER_CONTACT bpc ON bpc.BUSINESS_PARTNER_CONTACT = p.CLIENT_CONTACT  
                WHERE p.policy = {p_id}
                    """, con=aumine_conn_str)

    elif source_system.lower() == 'aumine_aum':  
        df = pd.read_sql(f"""
                SELECT DISTINCT p.policy as source_policy_id , rc.CLASS_NAME as class_name, 
                p2.program as program, ppt.policy_type_name as policy_type_name, 
                p2.PROGRAM_NAME as program_name, C.COMPANY_ABBR_NAME as company_abbr_name
                ,CASE 	
                        WHEN rc.CLASS_NAME = '9RD' AND p2.program = 10006 AND ppt.policy_type_name = '276' THEN '9ce9b297-56a6-42eb-99c4-7a7997bcdc88'
                        WHEN rc.CLASS_NAME = 'ASC' AND p2.program = 10006 AND ppt.policy_type_name = '272' THEN '21da17c3-3e5e-44d1-948c-2050c0b87369'
                        WHEN rc.CLASS_NAME = 'ADS' AND p2.program = 10006 AND ppt.policy_type_name = '266' THEN '6739b6c6-d524-4594-a89a-f41d091d79a4'
                        WHEN rc.CLASS_NAME = '140' AND p2.program = 10006 AND ppt.policy_type_name = '266' THEN '5879a8c2-e63b-49a1-94dd-1a64d829622f'
                        WHEN rc.CLASS_NAME = 'AMI' AND p2.program = 10006 AND ppt.policy_type_name = '272' THEN 'e725439b-a69a-4502-a37e-1be7868c4d66'
                        WHEN rc.CLASS_NAME = '156' AND p2.program = 10006 AND ppt.policy_type_name = '266' THEN 'de3f6c97-737e-4e5d-b627-8e89a0cc18d5'	
                        WHEN rc.CLASS_NAME = 'WRE' AND p2.program = 10006 AND ppt.policy_type_name = '266' THEN 'a0fe15b5-86a9-468f-8dbb-19d3c6a64eed'
                        WHEN rc.CLASS_NAME = 'INVOLFIRE' AND p2.program = 10006 AND ppt.policy_type_name = '299' THEN '3af30b2b-b126-4a77-9370-e49fbe93a953'
                        WHEN rc.CLASS_NAME = 'BUSACT' AND p2.program = 10006 AND ppt.policy_type_name = '299' THEN 'd3c52763-34ec-44fe-aa49-56dde45502ed'
                        WHEN rc.CLASS_NAME = 'CMPCONF' AND p2.program = 10006 AND ppt.policy_type_name = '299' THEN 'd99578e8-6d67-455d-8a62-48925ac16c6e'
                        WHEN rc.CLASS_NAME = 'CCC' AND p2.program = 10006 AND ppt.policy_type_name = '274' THEN '5a935a1e-1fa7-44be-ad39-46437decb33c'
                        WHEN rc.CLASS_NAME = '696,CG,607,UNS' AND p2.program = 10006 AND ppt.policy_type_name = '274' THEN 'b522451e-9a80-4f68-b781-427b76d040ca'
                        WHEN rc.CLASS_NAME = 'CLUB' AND p2.program = 10006 AND ppt.policy_type_name = '299' THEN '812b1780-b87c-473f-ac7f-d2dcdc7fd76f'
                        WHEN rc.CLASS_NAME = '697' AND p2.program = 10006 AND ppt.policy_type_name IN ('266','276') THEN '60a046a2-8109-4439-b416-84e0d6f4c7ec'
                        WHEN rc.CLASS_NAME = 'YOI' AND p2.program = 10006 AND ppt.policy_type_name = '276' THEN '74bdf985-9779-4f62-9268-7a02400b4ab4'
                        WHEN rc.CLASS_NAME = 'DAN' AND p2.program = 10006 AND ppt.policy_type_name IN ('261','276','268') THEN '9bc68d6a-66cf-4e53-a3c8-5d7183cfc44f'
                        WHEN rc.CLASS_NAME = '669' AND p2.program = 10006 AND ppt.policy_type_name IN ('261','268','264') THEN '1d1966e9-0993-49cf-894c-061cd5ddaeda'
                        WHEN rc.CLASS_NAME = '670' AND p2.program = 10006 AND ppt.policy_type_name = '276' THEN '21cca7d9-c062-4645-8512-f5ffaee9acb8'
                        WHEN rc.CLASS_NAME = '607' AND p2.program = 10006 AND ppt.policy_type_name = '264' THEN '40bdaa47-c28d-4bd5-b1c8-512adbe62b6f'
                        WHEN rc.CLASS_NAME = '667' AND p2.program = 10006 AND ppt.policy_type_name = '268' THEN '2d198bd8-65ac-48df-a86d-207f58e927e0'
                        WHEN rc.CLASS_NAME = 'WED' AND p2.program = 10006 AND ppt.policy_type_name = '277' THEN '0e5e73b7-d954-4f5e-992d-30f3efee140e'
                        WHEN p2.PROGRAM_NAME = 'MI_APP' AND ppt.policy_type_name = 'MIO' THEN '9dff6e21-3b39-4a02-8252-7083a9c8d165'
                        WHEN p2.PROGRAM_NAME = 'CL_APP' AND ppt.policy_type_name = 'MIO' THEN '7bd52cbe-3b38-4608-8ca8-c6279ebfaa22'
                        WHEN p2.PROGRAM_NAME = 'CL_APP' AND ppt.policy_type_name = 'MID' THEN 'c42ae65e-0b69-4b4f-83a1-fb2327fb73fe'
                        WHEN p2.PROGRAM_NAME = 'CL_APP' AND ppt.policy_type_name = 'BOP' THEN 'a9db9d50-2336-4758-a605-d8ce4d104760'
                        WHEN p2.PROGRAM_NAME = 'CL_APP' AND ppt.policy_type_name = 'BOP' THEN 'd766e589-2315-436b-b8cf-17c18714cbe1'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '272' THEN '47d2549b-256f-46af-86b0-2f982a4762c6'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '324' THEN 'c2555a7a-802b-4605-b9a2-55e59f7e24d3'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '274' THEN '3d8f23c8-20e1-461a-8499-6690bd46a90d'
                        WHEN rc.CLASS_NAME = '163' AND p2.program = 10006 AND ppt.policy_type_name = '299' THEN '032e5413-678f-45dd-b0fb-1410be19edf0'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '310' THEN '1cb5799f-4d86-4c2f-b456-3bcb07a0685e'
                        WHEN rc.CLASS_NAME = '690' AND p2.program = 10006 AND ppt.policy_type_name = '263' THEN 'c85ccff7-5b35-40f2-884d-35dc53a76989'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '263' THEN '4973e885-c949-4805-af9b-7a34e26e2ceb'
                        WHEN rc.CLASS_NAME IN('A06','C30') AND p2.program = 10006 AND ppt.policy_type_name = '263' THEN 'd1c4884c-393b-4140-b4c5-64c467e95f3d'
                        WHEN p2.program = 10006 AND ppt.policy_type_name = '299' THEN '50e108f5-8ee8-42fc-9c5a-34164251b8f8'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 10000153 AND ppt.policy_type_name = 'MIO' THEN '	'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 10000153 AND ppt.policy_type_name = 'MID' THEN 'b7e0862e-fe36-45d8-8af4-20c72a6e23f3'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name = 'MUSB' THEN 'f66bf99e-8ae3-4efd-bf87-5e940294fcbe'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name IN ('PRSS','PRSB') THEN '6f94c217-4c47-41ae-ba2d-341374856094'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name IN ('CORS', 'CORB') THEN '91abeb85-81d5-469f-93aa-1a557cceed69'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name IN ('DLR2','DLR4') THEN '00d9e32f-f02f-4f59-a8fe-75b38bd22f6e'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name = 'EXH' THEN 'c03ee990-5ddf-4ac0-b787-02856db10558'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 10000153 AND ppt.policy_type_name = 'MIA' THEN '47d723f0-1066-4676-944c-332cea71d687'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name = 'CONV' THEN 'c0515d2c-2fb9-4b95-94c3-5a4c729734a2'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.program = 100      AND ppt.policy_type_name IN ('SMUSAA','SMUSA') THEN '2090587e-429e-4a89-9f52-80411e3fed52'
                        WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.PROGRAM_NAME like 'PL_%' THEN '92aa68c8-e64c-4255-b73b-16f4fd7ed8a3'
                        -- WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.PROGRAM_NAME like 'CL_%'  THEN 'd766e589-2315-436b-b8cf-17c18714cbe1'
                        -- WHEN C.COMPANY_ABBR_NAME = 'HTB' AND p2.PROGRAM_NAME like 'CL_%' THEN 'a9db9d50-2336-4758-a605-d8ce4d104760'
                            WHEN p2.DESCRIPTION = 'Manufactured Homes' THEN 'e65bf5d1-3ba2-4c89-ad82-45845809b681'
                        WHEN p2.DESCRIPTION = 'Manufactured Homes Flood' THEN '638ce373-faf9-4693-8171-c5fcd42cfb8a'
                    ELSE NULL END AS product_id
            FROM AuMine.policy p
            INNER JOIN AuMine.Company C ON C.COMPANY = p.COMPANY
            INNER JOIN AuMine.Submission S ON S.SUBMISSION = p.SUBMISSION
            INNER JOIN AuMine.Insured I ON S.insured = I.insured
            INNER JOIN AuMine.PROGRAM_POLICY_TYPE ppt ON p.PROGRAM_POLICY_TYPE = ppt.PROGRAM_POLICY_TYPE
            INNER JOIN AuMine.PROGRAM p2 ON p2.PROGRAM = ppt.PROGRAM
            INNER JOIN AuMine.business_partner bp ON p.CLIENT = bp.BUSINESS_PARTNER
            INNER JOIN AuMine.POLICY_LOCATION pl ON pl.POLICY = p.POLICY
            LEFT JOIN AUMine.Policy_Risk prs ON prs.Policy = p.Policy
            LEFT JOIN AUMine.Risk_Class rc ON rc.Risk_Class = prs.RIsk_Class
            LEFT JOIN AuMine.BUSINESS_PARTNER_CONTACT bpc ON bpc.BUSINESS_PARTNER_CONTACT = p.CLIENT_CONTACT
            WHERE p.policy = {p_id}
                    """, con=aumine_conn_str)  

    if(len(df)>0):
            return df.to_dict('records')[0]
    else:
            return None

