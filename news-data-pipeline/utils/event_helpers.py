"""
Helper functions for GDELT event processing
"""

from datetime import datetime
from typing import Optional


def get_event_description(event_code: str) -> str:
    """
    Get human-readable description for CAMEO event code.
    Full CAMEO taxonomy: http://data.gdeltproject.org/documentation/CAMEO.Manual.1.1b3.pdf
    """
    if not event_code:
        return "Unknown event"
    
    # Major CAMEO event categories
    categories = {
        '01': 'Make public statement',
        '010': 'Make statement, not specified',
        '011': 'Decline comment',
        '012': 'Make pessimistic comment',
        '013': 'Make optimistic comment',
        '014': 'Consider policy option',
        '015': 'Acknowledge or claim responsibility',
        
        '02': 'Appeal',
        '020': 'Appeal, not specified',
        '021': 'Appeal for material cooperation',
        '022': 'Appeal for diplomatic cooperation',
        '023': 'Appeal for aid',
        '024': 'Appeal for political reform',
        
        '03': 'Express intent to cooperate',
        '030': 'Express intent to cooperate, not specified',
        '031': 'Express intent to engage in material cooperation',
        '032': 'Express intent to engage in diplomatic cooperation',
        
        '04': 'Consult',
        '040': 'Consult, not specified',
        '041': 'Discuss by telephone',
        '042': 'Make a visit',
        
        '05': 'Engage in diplomatic cooperation',
        '050': 'Engage in diplomatic cooperation, not specified',
        '051': 'Praise or endorse',
        '052': 'Defend verbally',
        '053': 'Rally support on behalf of',
        
        '06': 'Engage in material cooperation',
        '060': 'Engage in material cooperation, not specified',
        '061': 'Cooperate economically',
        '062': 'Cooperate militarily',
        '063': 'Engage in judicial cooperation',
        
        '07': 'Provide aid',
        '070': 'Provide aid, not specified',
        '071': 'Provide economic aid',
        '072': 'Provide military aid',
        '073': 'Provide humanitarian aid',
        
        '08': 'Yield',
        '080': 'Yield, not specified',
        '081': 'Ease administrative sanctions',
        '082': 'Ease political dissent',
        '083': 'Accede to requests or demands',
        
        '09': 'Investigate',
        '090': 'Investigate, not specified',
        '091': 'Investigate crime, corruption',
        '092': 'Investigate human rights abuses',
        '093': 'Investigate military action',
        
        '10': 'Demand',
        '100': 'Demand, not specified',
        '101': 'Demand material cooperation',
        '102': 'Demand diplomatic cooperation',
        '103': 'Demand aid, protection',
        
        '11': 'Disapprove',
        '110': 'Disapprove, not specified',
        '111': 'Criticize or denounce',
        '112': 'Accuse',
        
        '12': 'Reject',
        '120': 'Reject, not specified',
        '121': 'Reject material cooperation',
        '122': 'Reject request or demand',
        '123': 'Reject plan, agreement',
        
        '13': 'Threaten',
        '130': 'Threaten, not specified',
        '131': 'Threaten non-force',
        '132': 'Threaten to reduce relations',
        '133': 'Threaten with force',
        
        '14': 'Protest',
        '140': 'Protest, not specified',
        '141': 'Demonstrate or rally',
        '142': 'Conduct hunger strike',
        '143': 'Conduct strike or boycott',
        '144': 'Obstruct passage, block',
        
        '15': 'Exhibit force posture',
        '150': 'Exhibit force posture, not specified',
        '151': 'Increase military alert status',
        '152': 'Mobilize or increase armed forces',
        
        '16': 'Reduce relations',
        '160': 'Reduce relations, not specified',
        '161': 'Reduce or break relations',
        '162': 'Reduce or stop aid',
        '163': 'Halt negotiations',
        
        '17': 'Coerce',
        '170': 'Coerce, not specified',
        '171': 'Seize or damage property',
        '172': 'Impose administrative sanctions',
        '173': 'Arrest, detain',
        
        '18': 'Assault',
        '180': 'Assault, not specified',
        '181': 'Abduct, hijack, take hostage',
        '182': 'Physically assault',
        
        '19': 'Fight',
        '190': 'Fight, not specified',
        '191': 'Impose blockade',
        '192': 'Occupy territory',
        '193': 'Engage in armed conflict',
        
        '20': 'Use unconventional mass violence',
        '200': 'Use unconventional mass violence, not specified',
        '201': 'Engage in mass expulsion',
        '202': 'Engage in mass killings',
    }
    
    # Try to get exact match, then fall back to root code
    if event_code in categories:
        return categories[event_code]
    
    # Try 2-digit root code
    root_code = event_code[:2]
    if root_code in categories:
        return categories[root_code]
    
    return f"Event code {event_code}"


def convert_date_to_iso(sqldate: int) -> str:
    """Convert GDELT SQLDATE (YYYYMMDD) to ISO format"""
    try:
        date_str = str(sqldate)
        if len(date_str) == 8:
            year = date_str[:4]
            month = date_str[4:6]
            day = date_str[6:8]
            return f"{year}-{month}-{day}"
        return date_str
    except:
        return str(sqldate)


def convert_timestamp_to_iso(dateadded: int) -> str:
    """Convert GDELT DATEADDED (YYYYMMDDHHmmss) to ISO format"""
    try:
        date_str = str(dateadded)
        if len(date_str) == 14:
            dt = datetime.strptime(date_str, "%Y%m%d%H%M%S")
            return dt.isoformat() + "Z"
        return date_str
    except:
        return str(dateadded)


def get_quad_class_name(quad_class: int) -> str:
    """
    Get name for CAMEO quad class
    1 = Verbal Cooperation
    2 = Material Cooperation
    3 = Verbal Conflict
    4 = Material Conflict
    """
    quad_names = {
        1: "Verbal Cooperation",
        2: "Material Cooperation",
        3: "Verbal Conflict",
        4: "Material Conflict",
    }
    return quad_names.get(quad_class, "Unknown")
