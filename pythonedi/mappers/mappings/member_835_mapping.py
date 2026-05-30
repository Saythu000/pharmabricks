"""
Declarative pyedi Mapping Definition matching member_7.12 JSON Schema from EDI 835 Claim Payments/Remittance Advice
"""

MEMBER_835_MAPPING_DEFINITION = {
    "name": "Member 835 Remittance Claims Schema Mapping",
    "mapping_type": "only_mapped",

    "expressions": {
        "TEMPLATE": "detail.unmapped",
        
        # Core mapped demographics from Claim Inbound Loop (2100)
        "UNIQUEPERSONKEY": "detail.claim_payment_loop.patient_name_NM1.insured_id",
        "BENEFICIARYID": "detail.claim_payment_loop.patient_name_NM1.insured_id",
        "MEDICAIDID": "detail.claim_payment_loop.patient_name_NM1.insured_id",
        "LASTNAME": "detail.claim_payment_loop.patient_name_NM1.insured_last_name",
        "FIRSTNAME": "detail.claim_payment_loop.patient_name_NM1.insured_first_name",
        "MIDDLEINITIAL": "detail.claim_payment_loop.patient_name_NM1.insured_middle_name",
        "DATEOFBIRTH": "detail.unmapped",
        "GENDER": "detail.unmapped",
        
        # Permanent Address Information (Not in 835, defaults to unmapped)
        "PERMANENTADDRESSLINE1": "detail.unmapped",
        "PERMANENTADDRESSLINE2": "detail.unmapped",
        "PERMANENTCITY": "detail.unmapped",
        "PERMANENTSTATE": "detail.unmapped",
        "PERMANENTZIPCODE": "detail.unmapped",
        "PERMANENTCOUNTY": "detail.unmapped",
        
        # Communication
        "TELEPHONENUMBER": "detail.unmapped",
        "EMAIL": "detail.unmapped",
        "FAX": "detail.unmapped",
        
        # Mailing Address
        "MAILINGADDRESSLINE1": "detail.unmapped",
        "MAILINGADDRESSLINE2": "detail.unmapped",
        "MAILINGCITY": "detail.unmapped",
        "MAILINGSTATE": "detail.unmapped",
        "MAILINGZIPCODE": "detail.unmapped",
        "MAILINGCOUNTY": "detail.unmapped",
        
        # Caretaker Info
        "CARETAKERFIRSTNAME": "detail.unmapped",
        "CARETAKERLASTNAME": "detail.unmapped",
        "CARETAKERMIDDLEINITIAL": "detail.unmapped",
        
        # Demographics details
        "RACE": "detail.unmapped",
        "RACEDATASOURCE": "detail.unmapped",
        "ETHNICITY": "detail.unmapped",
        "ETHNICITYDATASOURCE": "detail.unmapped",
        
        # Languages
        "SPOKENLANGUAGE": "detail.unmapped",
        "SPOKENLANGUAGESOURCE": "detail.unmapped",
        "WRITTENLANGUAGE": "detail.unmapped",
        "WRITTENLANGUAGESOURCE": "detail.unmapped",
        "OTHERLANGUAGE": "detail.unmapped",
        "OTHERLANGUAGESOURCE": "detail.unmapped",
        
        # Identifiers & Attributes
        "USCITIZEN": "detail.unmapped",
        "DECEASEDDATE": "detail.unmapped",
        "MASKEDMEMBERID": "detail.unmapped",
        "ENROLLEEEDUCATION": "detail.unmapped",
        "ENROLLEEEMPLOYMENT": "detail.unmapped",
        
        # Alternate Keys
        "ALTERNATEKEY1": "detail.unmapped",
        "ALTERNATEKEY2": "detail.unmapped",
        "ALTERNATEKEY3": "detail.unmapped",
        "ALTERNATEKEY4": "detail.unmapped",
        "ALTERNATEKEY5": "detail.unmapped",
        "ALTERNATEKEY6": "detail.unmapped",
        "ALTERNATEKEY7": "detail.unmapped",
        "ALTERNATEKEY8": "detail.unmapped",
        "ALTERNATEKEY9": "detail.unmapped",
        "ALTERNATEKEY10": "detail.unmapped"
    }
}
