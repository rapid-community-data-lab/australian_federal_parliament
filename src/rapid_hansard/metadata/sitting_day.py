from dataclasses import dataclass, InitVar, field
from typing import Collection, Any
import datetime as dt
from rapid_hansard.metadata.chamber import Chamber

from rapid_hansard import __version__

default_method = (
    "The original transcript from ParlInfo (https://parlinfo.aph.gov.au) was downloaded and processed with "
    "the rapid_hansard (https://github.com/rapid-community-data-lab/australian_federal_parliament) utility "
    f"version {__version__} by RAPID-CDL (https://rapid-cdl.edu.au). "
    f"This dataset was produced on {dt.date.today()}. See the individual sitting transcripts for details of from where "
    "and when each original file was downloaded."
)


@dataclass
class License:
    text: str
    url: str | None = None


def generate_transcript_id(date: dt.date, chamber: Chamber) -> str:
    return f"{date.isoformat()}_{chamber.name_without_spaces(sep="-")}_transcript"


@dataclass
class SittingTranscript:
    parliament: str
    chamber: Chamber
    date: dt.date
    parliament_house_id: str
    original_source: str
    original_retrieved_at: str
    speakers: Collection[Any] | None = None
    markup_type: str | None = None
    id: str | None = None
    original_last_modified: str | None = None

    def __post_init__(self):
        if self.id is None:
            self.id = generate_transcript_id(self.date, self.chamber)


@dataclass
class TranscriptDataset:
    title: str
    version: str
    transcripts: Collection[SittingTranscript]
    license: License
    uri: str|None = None
    processing_method: str = default_method
