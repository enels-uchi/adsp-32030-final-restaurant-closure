"""Main neighborhoods per Chicago ZIP code (approximate: ZIP codes cross neighborhood and community-area lines).
Used only as labels in the dashboard."""

ZIP_NEIGHBORHOODS = {
    "60601": "Loop, New Eastside", "60602": "Loop", "60603": "Loop", "60604": "Loop", "60605": "South Loop",
    "60606": "West Loop, Loop", "60607": "West Loop, UIC", "60608": "Pilsen, Bridgeport", "60609": "Back of the Yards, Bridgeport",
    "60610": "Old Town, Near North", "60611": "Streeterville, River North", "60612": "Near West Side, Medical District",
    "60613": "Lakeview, Uptown", "60614": "Lincoln Park", "60615": "Hyde Park, Kenwood", "60616": "Chinatown, South Loop",
    "60617": "South Chicago, East Side", "60618": "Avondale, North Center", "60619": "Chatham, Avalon Park",
    "60620": "Auburn Gresham, Chatham", "60621": "Englewood", "60622": "Wicker Park, Ukrainian Village",
    "60623": "Little Village, North Lawndale", "60624": "Garfield Park", "60625": "Lincoln Square, Albany Park",
    "60626": "Rogers Park", "60628": "Roseland, Pullman", "60629": "Chicago Lawn, West Lawn",
    "60630": "Jefferson Park, Portage Park", "60631": "Edison Park, Norwood Park", "60632": "Brighton Park, Archer Heights",
    "60633": "Hegewisch", "60634": "Dunning, Belmont Cragin", "60636": "West Englewood", "60637": "Woodlawn, Hyde Park",
    "60638": "Garfield Ridge, Clearing", "60639": "Belmont Cragin, Hermosa", "60640": "Uptown, Andersonville",
    "60641": "Portage Park, Irving Park", "60642": "River West, Goose Island", "60643": "Beverly, Morgan Park",
    "60644": "Austin", "60645": "West Ridge", "60646": "Sauganash, Edgebrook", "60647": "Logan Square, Bucktown",
    "60649": "South Shore", "60651": "Humboldt Park, Austin", "60652": "Ashburn", "60653": "Bronzeville, Kenwood",
    "60654": "River North", "60655": "Mount Greenwood", "60656": "Norwood Park, O'Hare", "60657": "Lakeview",
    "60659": "West Ridge, North Park", "60660": "Edgewater", "60661": "West Loop", "60666": "O'Hare",
    "60707": "Montclare, Galewood", "60827": "Riverdale",
}


def neighborhood(zip_code) -> str:
    return ZIP_NEIGHBORHOODS.get(str(zip_code or "")[:5], "")
