from dataclasses import dataclass

@dataclass
class License:
    abbreviation: str
    text: str
    url: str


RAPID_DEFAULT_LICENSE = License(
    abbreviation = "CC BY-NC-ND 4.0",
    text = "Creative Commons Attribution Non Commercial No Derivatives 4.0 International",
    url = "https://creativecommons.org/licenses/by-nc-nd/4.0/"
)