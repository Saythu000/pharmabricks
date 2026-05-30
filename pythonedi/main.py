from .parsers.edi_parser import EDIParser
from .formatters.transaction_formatters import TransactionFormatter
from .mappers.mappings.schema_mapper import ETLSchemaMapper
from .mappers.mappings.csv_schema_mapper import CSVSchemaMapper
from .consolidation.csvconverter import CSVConverter
from .tables.processors import *

import psycopg2

def detect_format_type(generic_json: dict) -> str:
    """
    Detect the EDI format type (837P, 837I, 834, 835) dynamically from generic_json.
    """
    if not generic_json:
        return "837P"
    
    transaction_type = str(generic_json.get("transaction_type", "")).strip()
    map_file = str(generic_json.get("map_file", "")).strip()
    
    if transaction_type == "834":
        return "834"
    elif transaction_type == "835":
        return "835"
    elif transaction_type == "837":
        if "X223" in map_file or "837I" in map_file or "institutional" in map_file.lower():
            return "837I"
        else:
            return "837P"
            
    # Fallback to functional group code
    fg = str(generic_json.get("functional_group", "")).strip()
    if fg == "BE":
        return "834"
    elif fg == "HP":
        return "835"
    elif fg == "HC":
        if "X223" in map_file or "837I" in map_file or "institutional" in map_file.lower():
            return "837I"
        else:
            return "837P"
            
    return "837P"

parser = EDIParser()
formatter = TransactionFormatter()
schema_mapper = ETLSchemaMapper()

generic_json = parser.parse("samples/dummy_data.txt")
print("Parsed result:", generic_json)
structured_json = formatter.format(generic_json)
print("\n\n\n\nFormatted result:", structured_json)
result = schema_mapper.map(structured_json, generic_json=generic_json)
print("\n\n\n\nMapped result:", result)

try:
    conn = psycopg2.connect(
        host="localhost",
        database="edi",
        user="postgres",
        password="12345"
    )

    InterchangeProcessor(conn).process(result)
    FunctionalGroupProcessor(conn).process(result)
    # TransactionHeaderProcessor(conn).process(result)
    SubmitterProcessor(conn).process(result)
    ReceiverProcessor(conn).process(result)
    BillingProviderProcessor(conn).process(result)
    RenderingProviderProcessor(conn).process(result)
    SubscriberProcessor(conn).process(result)
    PayerProcessor(conn).process(result)
    ClaimProcessor(conn).process(result)
    ClaimDatesProcessor(conn).process(result)
    DiagnosisProcessor(conn).process(result)
    ServiceLineProcessor(conn).process(result)

    # MedicalClaimHeaderProcessor(conn).process(result)

    conn.commit()
    conn.close()
    print("Database Ingestion Completed Successfully.\n")
except psycopg2.OperationalError as e:
    print(f"\n[WARNING] PostgreSQL connection failed: {e}")
    print("[INFO] Skipping database ingestion. Proceeding to CSV Consolidation Layer.\n")

# -----------------------------------
# Consolidation Layer (CSV Export)
# -----------------------------------
print("\n--- Starting CSV Export Pipeline ---")
csv_mapper = CSVSchemaMapper()
format_type = detect_format_type(generic_json)
print(f"Detected EDI format type: {format_type}")
member_mapped = csv_mapper.map_member(structured_json, generic_json=generic_json, format_type=format_type)
claims_mapped = csv_mapper.map_claims(structured_json, generic_json=generic_json)

converter = CSVConverter(schemas_dir="bis-datalake-dev/JSON/Schema")
converter.convert_members(member_mapped, "output/member_7.12.csv")
converter.convert_claims(claims_mapped, "output/claims_7.12.csv")
print("--- CSV Export Pipeline Completed Successfully ---\n")