# pyrefly: ignore [missing-import]
from pyedi import SchemaMapper
from .schema_mapper import ETLSchemaMapper
from .member_7_12_mapping import MEMBER_7_12_MAPPING_DEFINITION
from .submitted837professionaloutboundclaims_mapping import SUBMITTED837PROFESSIONALOUTBOUNDCLAIMS_MAPPING_DEFINITION
from .member_837p_mapping import MEMBER_837P_MAPPING_DEFINITION
from .member_837i_mapping import MEMBER_837I_MAPPING_DEFINITION
from .member_834_mapping import MEMBER_834_MAPPING_DEFINITION
from .member_835_mapping import MEMBER_835_MAPPING_DEFINITION


class CSVSchemaMapper(ETLSchemaMapper):

    def __init__(self):
        super().__init__()
        self.member_mapper = SchemaMapper(MEMBER_7_12_MAPPING_DEFINITION)
        self.claims_mapper = SchemaMapper(SUBMITTED837PROFESSIONALOUTBOUNDCLAIMS_MAPPING_DEFINITION)
        self.member_837p_mapper = SchemaMapper(MEMBER_837P_MAPPING_DEFINITION)
        self.member_837i_mapper = SchemaMapper(MEMBER_837I_MAPPING_DEFINITION)
        self.member_834_mapper = SchemaMapper(MEMBER_834_MAPPING_DEFINITION)
        self.member_835_mapper = SchemaMapper(MEMBER_835_MAPPING_DEFINITION)

    def map_member(self, structured_json: dict, generic_json: dict = None, format_type: str = "837P") -> dict:
        """
        Map subscriber details to member CSV keys dynamically based on format_type
        """
        if generic_json:
            structured_json = self.normalize(structured_json, generic_json)
        
        format_upper = str(format_type).upper()
        if "837P" in format_upper:
            return self.member_837p_mapper.map(structured_json)
        elif "837I" in format_upper:
            return self.member_837i_mapper.map(structured_json)
        elif "834" in format_upper:
            return self.member_834_mapper.map(structured_json)
        elif "835" in format_upper:
            return self.member_835_mapper.map(structured_json)
        else:
            return self.member_mapper.map(structured_json)

    def map_claims(self, structured_json: dict, generic_json: dict = None) -> dict:
        """
        Map claim loops to flat professional claim CSV keys
        """
        if generic_json:
            structured_json = self.normalize(structured_json, generic_json)
        return self.claims_mapper.map(structured_json)

