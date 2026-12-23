"""
A reworked parsing of transcripts, using html.parser.HTMLParser to address both the
XML and SGML generations of transcripts.

Python's inbuilt HTML parser is used to parse transcripts linearly. Appropriate markup
sequences from different eras of transcript handling are transformed into a sequence of
linear events.

This is designed to:

1. Handle XML and SGML at the same time.
2. Attend to all the weird and wonderful details of transcripts and how they're
structured, while still getting as much useful information out of them.
3. Make sure we're systematically handling all of the content.
4. Be more robust to future changes.

See also: index_markup_tags.py and the inventory-tags CLI functionality for creating
an inventory of all the elements that exist.

"""

import collections
import concurrent.futures as cf
import dataclasses as dc
import datetime as dt
import html.parser
import itertools
import re
import sqlite3
import time
import typing
import xml.etree.ElementTree as ET
import logging
from pathlib import Path

from ...metadata.chamber import CHAMBER_NAME_MAP
from rapid_hansard import __version__ as rapid_hansard_version


rapid_hansard_schema_version = "2026-12-03"


logger = logging.getLogger(__name__)


@dc.dataclass
class Element:
    tag: str
    attrs: dict[str, str]
    # For debugging - take us to the line and character where the tag starts.
    start_pos: tuple[int, int]

    # the sequence number of the element in opening order of the doc.
    # elements are stored as a list in document opening order for processing.
    sequence_no: int

    # The enclosing elements for this one.
    enclosed_by: list[int]

    # Data is keyed from the last tag's (open or close) idx sequence number, so we can
    # reassemble things in the right order for data elements where there are weird
    # nestings of structural units.
    data: dict[int, str] = dc.field(default_factory=dict)

    # The index of the elements fully enclosed by this element (from sequence_no:
    # enclosed_sequence_no). Not populated until the element is closed.
    enclosed_sequence_no: int | None = None


class TranscriptLinearElementsParser(html.parser.HTMLParser):
    def __init__(self, transcript_markup_type: typing.Literal["xml", "sgml"] = "xml"):
        """
        Creates a serialised stream of elements from an SGML or XML transcript.

        This is the first step in parsing, and is intended to handle:

        1. The SGML missing closing tag rules by inspection of the structure.
        2. Handle non-regular applications of the structural elements, to ensure we're
           capturing as much detail as possible.

        For an example of the second case, see this question and answer from the House
        of Reps on June 16 2003:

        https://parlinfo.aph.gov.au/parlInfo/search/display/display.w3p;db=CHAMBER;id=chamber%2Fhansardr%2F2003-06-16%2F0058;query=Id%3A%22chamber%2Fhansardr%2F2003-06-16%2F0000%22

        In this case the question and answer are encoded as (simplifying):

        <question>
            <para>question text
                <answer>
                    <para>answer text</para>
                </answer>
            </para>
        </question>

        To treat this properly we need to be able to parse this as a sequence more like:

        <question>
            <para>question text
            </para>
        </question>
        <answer>
            <para>answer text</para>
        </answer>

        In other words we need to hoist the answer element out and treat it as distinct
        from the question it's contained within. We can only do this here because of
        the distinct semantics of the content of the the transcripts, and the fact that
        transcript are inherently linear. We can impose an ordering where even though
        the answer is nested inside the question, the answer is still after the
        question.

        """
        super().__init__()

        # The sequence number of each tag (open or closing) in the transcript, so we can
        # process them in transcript order later. Self-closing tags are treated as an
        # open then an immediate close. We need to keep track of closes and opens here
        # because data can be fragmented by enclosed elements.
        #
        # This shouldn't be confused with the open_tag_index
        self.current_tag_sequence = 0

        # Current count of elements in this transcript
        self.element_count = 0

        # Linear sequence of elements - at completion contains info about all elements
        # in the transcript.
        self.elements: list[Element] = []

        # Indices of the currently open elements, so we can quickly jump back over
        # closed elements in front of them.
        self.open_elements: list[int] = []

        if transcript_markup_type == "xml":
            self.handle_starttag = self.handle_starttag_balanced
            self.handle_endtag = self.handle_endtag_balanced
        else:
            self.handle_starttag = self.handle_starttag_sgml
            self.handle_endtag = self.handle_endtag_sgml

    def handle_starttag_balanced(self, tag, attrs):
        """
        Create elements in the order of their creation in the document.

        Mostly sets up housekeeping. For the balanced case (XML) this is simple.

        """

        e = Element(
            tag, attrs, self.getpos(), self.element_count, self.open_elements.copy()
        )
        self.elements.append(e)
        self.open_elements.append(self.element_count)
        self.element_count += 1
        self.current_tag_sequence += 1

    def handle_starttag_sgml(self, tag, attrs):
        """
        Like handle_starttag_balanced, but checks for SGML implicit closure rules first.

        """

        self.handle_starttag_balanced(tag, attrs)

        # Immediately close self closing tags.
        if tag in {
            "graphic",
            "spanspec",
            "colspec",
            "break",
            "tab",
        }:
            self.handle_endtag_balanced(tag)

    def handle_endtag_balanced(self, tag):
        """
        Handle an endtag where tags are always balanced (XML).

        """

        # Mark the open tag as closed by removing it from the index.
        open_element_idx = self.open_elements.pop()
        open_element = self.elements[open_element_idx]

        assert self.elements[open_element_idx].tag == tag

        open_element.enclosed_sequence_no = self.element_count

        self.current_tag_sequence += 1

    def handle_endtag_sgml(self, tag):
        """
        Like handle_endtag_balanced, but checks for SGML implicit closure rules first.

        """

        # Keep closing open tags until we get the open tag that matches the current one.
        # Effectively we're handling optional end tags by implicitly closing every
        # open tag contained within the element we're currently closing.
        # This is brute force, but shouldn't matter because we're going to pay attention
        # to the linear order of tags and not the specific nesting.
        while 1:
            # Mark the open tag as closed by removing it from the index.
            open_element_idx = self.open_elements.pop()
            open_element = self.elements[open_element_idx]

            open_element.enclosed_sequence_no = self.element_count

            self.current_tag_sequence += 1

            if self.elements[open_element_idx].tag == tag:
                break

    def handle_data(self, data):
        """
        Add data (fragment of an enclosed string) to the currently open tag.

        This handles data that is fragmented between sets of nested tags for the
        currently open tag, retaining the order of data.

        """

        # Don't bother handling data in the absence of an open tag.
        # This is mainly newlines after doctype declarations and the end of the file.
        if not self.open_elements:
            return

        open_element = self.elements[self.open_elements[-1]]
        open_element.data[self.current_tag_sequence] = data


# @dc.dataclass
# class ParagraphDetail:
#     """
#     Paragraph level details.

#     """

#     text: str
#     speaker: dict = dc.field(default_factory=dict)
#     timestamp: str | None = None


# def process_debate_info(element):
#     """
#     Extract information about the current state of the debate from the given element.

#     Returns an empty list if this element has no information about the debate.

#     """

#     info = []

#     if element.tag in ("debate"):
#         # Note slightly awkward - the standard library etree doesn't support full xpath
#         for debateinfo in itertools.chain(
#             # debateinfo is standard, there's a couple of instances of debate.info
#             element.findall("debateinfo"),
#             element.findall("debate.info"),
#         ):
#             info.append({elem.tag: elem.text for elem in debateinfo})

#     elif element.tag in (
#         # Standard forms:
#         "subdebate.1",
#         "subdebate.2",
#         "subdebate.3",
#         "subdebate.4",
#         # Mispellings/potential misuse
#         "subdeabte.1",
#         "subdebate",
#     ):
#         for debateinfo in itertools.chain(
#             # Standard
#             element.findall("subdebateinfo"),
#             # Couple of elements only
#             element.findall("subdebateinfo.1"),
#         ):
#             info.append({elem.tag: elem.text for elem in debateinfo})

#     return info


# def remove_para_markup(paragraph):
#     """
#     Extract plain text of paragraph, and normalise whitespace/newlines.

#     """

#     extracted_text = "".join(paragraph.itertext())

#     return " ".join(extracted_text.split())


# # The set of classes that indicate paragraph text that is not part of the speech itself.
# # There are a whole lot of these - the focus is on the major elements/common procedural
# # contextual info that is generated and would impact on text/searching.
# REMOVE_CLASSES = set(
#     [
#         "HPS-Electorate",
#         "HPS-Electorate1",
#         "HPS-GeneralIInterjecting",
#         "HPS-GeneralIInterjecting1",
#         "HPS-GeneralInterjecting",
#         "HPS-MemberAnswer",
#         "HPS-MemberAnswer1",
#         "HPS-MemberContinuation",
#         "HPS-MemberContinuation1",
#         "HPS-MemberIInterjecting",
#         "HPS-MemberInterjecting",
#         "HPS-MemberInterjecting1",
#         "HPS-MemberQuestion",
#         "HPS-MemberQuestion1",
#         "HPS-MemberSpeech",
#         "HPS-MemberSpeech1",
#         "HPS-MinisterialTitles",
#         "HPS-MinisterialTitles1",
#         "HPS-Ministry",
#         "HPS-OfficeAnswer",
#         "HPS-OfficeContinuation",
#         "HPS-OfficeContinuation1",
#         "HPS-OfficeIInterjecting",
#         "HPS-OfficeInterjecting",
#         "HPS-OfficeInterjecting1",
#         "HPS-OfficeQuestion",
#         "HPS-OfficeSpeech",
#         "HPS-OfficeSpeech1",
#         "HPS-Time",
#         "HPS-Time1",
#     ]
# )


# def remove_p_markup(paragraph):
#     """
#     Extract plain text of p, and normalise whitespace/newlines.

#     Accounts for inserted procedural text, which isn't needed for older para tags.

#     """

#     remove = REMOVE_CLASSES

#     to_process = [paragraph]
#     include_text = []

#     while to_process:
#         elem = to_process.pop()

#         # procedural/generated text tag, move on.
#         if elem.attrib.get("class", "") in remove:
#             # but make sure to keep the trailing tail of text, as that's valid.
#             if elem.tail:
#                 include_text.append(elem.tail)

#             continue

#         include_text.extend((elem.text or "", elem.tail or ""))
#         to_process.extend(reversed(elem))

#     # Join pieces back together and normalise line breaks from the markup.
#     extracted_text = " ".join("".join(include_text).split()).strip()

#     # Remove leading leftover brackets and punctuation from the procedural elements
#     # above.
#     return re.sub(r"^[()—\-: ]*", "", extracted_text)


# def process_xml_transcript(transcript_key, transcript_pdf_url, xml_str):
#     """
#     Extract text units from XML transcripts, with sufficient information about context.
#     """

#     try:
#         root = ET.fromstring(xml_str)
#     except ET.ParseError as e:
#         logger.exception(
#             f"Parsing (XML) error occurred for transcript {transcript_key}"
#         )
#         raise e

#     # Sitting information first - this is the basic information about the date, house,
#     # etc. and is the same across all of the elements in this transcript.
#     sitting = root.find("session.header")
#     sitting_info = {elem.tag: elem.text for elem in sitting}

#     # The context holds information from the parent elements - it may be added or
#     # extended as processing continues.
#     context = TranscriptContext()

#     # Note we're using a while loop and a queue to avoid Python limitations with
#     # recursion. We still process in depth first order though so we can assign sensible
#     # sequence numbers to the output processed items.

#     to_process = [(context, root)]
#     processed = []
#     speaker = {}

#     fragment_number = 0
#     fragment_type = None

#     while to_process:
#         context, element = to_process.pop()

#         tag = element.tag

#         # There's mostly no title associated with these, but they are still distinct
#         # procedural units. Notes:
#         #   - Questions and answers are usually part of the same fragment
#         #   - petitions rarely have embedded speeches - in some cases this will generate
#         #     a fragment_number that isn't used.
#         if tag in ("speech", "motionnospeech", "petition", "question", "answer"):
#             fragment_number += 1
#             fragment_type = tag

#         # Extract debate info if present.
#         new_debate_info = process_debate_info(element)

#         if new_debate_info:
#             last_speaker = {}

#             # Reset speakers when new debate context is started.
#             context = dc.replace(
#                 context,
#                 debate_info=tuple(
#                     itertools.chain(context.debate_info, new_debate_info)
#                 ),
#                 speaker={},
#             )

#         # Speaker information varies quite a bit. In newer transcripts, the talker tag
#         # appears only at the start of the speech for the person who has the call - the
#         # actual speaker and changes in speakers are marked in the individual p tags
#         # inside the talk.text entry and interjections/continuations are only
#         # represented in the classes/anchors applied.
#         elif tag == "talker":
#             speaker = {elem.tag: elem.text for elem in element}
#             context = dc.replace(context, speaker=speaker)

#         # Skip these (for now) - they occur only in the newest transcript format and are
#         # equivalent to the debate_info we've already collected. The only reason to
#         # look deeper into this is that for some areas such as bills, the reference IDs
#         # of the bills are (now) included in this section but not the debate info.
#         elif tag in ("debate.text", "subdebate.text"):
#             continue

#         # Finally - the thing we actually care about - the paragraphs of text
#         elif tag in ("p", "para"):
#             enclosed_tags = set()
#             enclosed_attributes = collections.defaultdict(set)

#             for e in element.iter():
#                 enclosed_tags.add(e.tag)

#                 for key, value in e.attrib.items():
#                     enclosed_attributes[key].add(value)

#             timestamp = None

#             # For new style paragraph tags, look for the speaker ID in the href.
#             if tag == "p":
#                 paragraph_text = remove_p_markup(element)

#                 # Reset speaker when we hit an interjection. This is to handle
#                 # non-specific (general is the word used in the css class)
#                 # interjections, which aren't attributable to a specific person, but
#                 # still interrupt the speech. These should always be followed by a
#                 # continuation or another interjection, so we'll reset this
#                 # eventually.
#                 for elem in element.iter():
#                     if "Interject" in elem.attrib.get("class", ""):
#                         speaker = {}

#                     if elem.attrib.get("class", "") in ("HPS-Time", "HPS-Time1"):
#                         if elem.text:
#                             timestamp = elem.text.strip()

#                 # Now try to find a real speaker.
#                 for anchor in element.iter("a"):
#                     # Check the type attrib as well, as there are anchors to the chamber
#                     # with a href but empty string type.
#                     if "href" in anchor.attrib and anchor.attrib.get("type", ""):
#                         speaker = {}
#                         speaker["name.id"] = anchor.attrib["href"]

#             else:
#                 paragraph_text = remove_para_markup(element)

#             para = ParagraphDetail(paragraph_text, timestamp=timestamp, speaker=speaker)

#             # Always attach the current speaker reference - this means that runs of
#             # paragraphs without otherwise attributing the speaker be assigned
#             # implicitly to the same speaker.
#             context = dc.replace(
#                 context,
#                 speaker=speaker,
#                 fragment_number=fragment_number,
#                 fragment_type=fragment_type,
#                 enclosed_tags=enclosed_tags,
#                 enclosed_attributes=enclosed_attributes,
#             )

#             processed.append((context, para))

#             # Continue as the leaf nodes are the p/para elements.
#             continue

#         # Pass through - the set of parent tags for this particular context. This is so
#         # we can defer processing a bit further down the track as most of these might
#         # only need a present/absent flag to indicate important structure.
#         context = dc.replace(
#             context, enclosing_tags=context.enclosing_tags | set([tag])
#         )

#         # Prep children for processing - note we append in reverse order so that the
#         # depth first order is preserved.
#         children = reversed(element)
#         for child in children:
#             to_process.append((context, child))

#     return transcript_key, transcript_pdf_url, "xml", sitting_info, processed


# def insert_processed_xml_transcript_detail(
#     processed_db,
#     sitting_id,
#     debate_id,
#     url,
#     transcript_pdf_url,
#     sitting_info,
#     paragraphs,
# ):
#     """
#     Insert final processed data into the database.

#     """

#     # Insert the sitting details.
#     processed_db.execute(
#         """
#         INSERT into sitting(sitting_id, url, transcript_pdf_url, date, chamber)
#             values(?, ?, ?, ?, ?)
#         """,
#         (
#             sitting_id,
#             url,
#             transcript_pdf_url,
#             sitting_info["date"],
#             CHAMBER_NAME_MAP[sitting_info["chamber"].lower()].name,
#         ),
#     )

#     # speaker_keys = set()

#     last_debate_title = None
#     next_debate = debate_id + 1
#     debate_no = 1

#     for sequence_no, (context, para) in enumerate(paragraphs):
#         debate_title = "\n".join(c.get("title", "") or "" for c in context.debate_info)

#         # Create a new debate sequence whenever the title changes.
#         if debate_title is not None and debate_title != last_debate_title:
#             processed_db.execute(
#                 """
#                 INSERT into debate values(?, ?, ?, ?)

#                 """,
#                 (next_debate, sitting_id, debate_no, debate_title),
#             )

#             debate_id = next_debate
#             next_debate += 1
#             debate_no += 1

#             last_debate_title = debate_title

#         speaker_id = para.speaker.get("name.id", None)
#         # parliamentary handbook is all uppercase, but transcripts occassionally use
#         # lower case, so normalise.
#         # Also normalise leading/trailing whitespace while we're at it.
#         if speaker_id is not None:
#             speaker_id = speaker_id.upper().strip()

#         fragment_number = context.fragment_number
#         fragment_type = context.fragment_type

#         processed_db.execute(
#             "INSERT into paragraph values(null, ?, ?, ?, ?, ?, ?, ?, ?)",
#             (
#                 sitting_id,
#                 sequence_no,
#                 speaker_id,
#                 debate_id,
#                 fragment_number,
#                 fragment_type,
#                 para.timestamp,
#                 para.text,
#             ),
#         )

#         para_id = list(processed_db.execute("SELECT last_insert_rowid()"))[0][0]

#         processed_db.executemany(
#             "INSERT into paragraph_enclosing_tag values(?, ?)",
#             ((para_id, tag) for tag in context.enclosing_tags),
#         )

#         processed_db.executemany(
#             "INSERT into paragraph_enclosed_tag values(?, ?)",
#             ((para_id, tag) for tag in context.enclosed_tags),
#         )

#         processed_db.executemany(
#             "INSERT into paragraph_enclosed_attribute values(?, ?, ?)",
#             (
#                 (para_id, attrib, value)
#                 for attrib, values in context.enclosed_attributes.items()
#                 for value in values
#             ),
#         )

#         # speaker_keys |= set(context.speaker.keys())

#     return next_debate


# remove_tags = (
#     "chamber.xscript",
#     "debate",
#     "debate.sub1",
#     "link",
#     "meta",
#     "para",
#     "question",
#     "row",
#     "emsg",
#     "graphic",
#     "qwn",
#     "talk.start",
#     "speech",
#     "emphasis",
#     "spanspec",
#     "proctext",
#     "sso",
#     "interject",
#     "break",
#     "colspec",
#     "tab",
# )

# remove_tags = re.compile(
#     "|".join(f"</?{tag}.*?>" for tag in remove_tags),
#     re.IGNORECASE | re.MULTILINE | re.DOTALL,
# )

# sgml_entity_replacements = {
#     "&half;": "½",
#     "&frac34;": "¾",
#     "&bull;": "•",
#     "&yen;": "¥",
#     "&mdash;": "—",
#     "&cent;": "¢",
#     "&frac23;": "⅔",
#     "&hyphen;": "-",
#     "&frac13;": "⅓",
#     "&dagger;": "†",
#     "&pound;": "£",
#     "&sup2;": "²",
#     "&frac14;": "¼",
#     "&rsquo;": "’",
#     # It's important this comes last - all other entities need to match first.
#     # This only appears unescaped in attributes, particularly ministerial roles.
#     "&": "&amp;",
# }

# entity_detector = re.compile("|".join(sgml_entity_replacements.keys()))


# def replace_sgml_entity(match):
#     return sgml_entity_replacements[match.group(0)]


# def chop_sgml_doctype(sgml_str):
#     """
#     Chop the SGML doctype and associated elements from the start of the document.

#     All SGML transcripts have an opening hansard tag.

#     """
#     start = "<HANSARD"

#     return start + sgml_str.partition(start)[2]


# def process_sgml_transcript(transcript_key, transcript_pdf_url, sgml_str):
#     """
#     Extract text units from SGML transcripts, with sufficient information about context.

#     """

#     # Chop off the (SGML) doctype declaration.
#     remove_doctype = chop_sgml_doctype(sgml_str)
#     # Brute force, remove tags we know aren't closed just to see what happens when we
#     # parse as if this was XML.
#     removed_unclosed_tags = remove_tags.sub("", remove_doctype)
#     # Replace remaining entities with unicode equivalents
#     transformed = entity_detector.sub(replace_sgml_entity, removed_unclosed_tags)

#     try:
#         root = ET.fromstring(transformed)
#     except ET.ParseError as e:
#         logger.exception(
#             f"Parsing (SGML) error occurred for transcript {transcript_key}. SKIPPING."
#         )

#     return transcript_key, transcript_pdf_url, "sgml", None, None

#     # # sitting information first - this is the basic information about the date, house,
#     # # etc. and is the same across all of the elements in this transcript.
#     # sitting = root.find("session.header")
#     # sitting_info = {elem.tag: elem.text for elem in sitting}

#     # # The context holds information from the parent elements - it may be added or
#     # # extended as processing continues.
#     # context = TranscriptContext()

#     # # Note we're using a while loop and a queue to avoid Python limitations with
#     # # recursion. We still process in depth first order though so we can assign sensible
#     # # sequence numbers.
#     # sequence_no = 0
#     # to_process = [(context, root)]
#     # processed = []

#     # while to_process:

#     #     context, element = to_process.pop()

#     #     tag = element.tag

#     #     # Extract debate info if present.
#     #     new_debate_info = process_debate_info(element)

#     #     if new_debate_info:
#     #         context = dc.replace(
#     #             context,
#     #             debate_info=tuple(
#     #                 itertools.chain(context.debate_info, new_debate_info)
#     #             ),
#     #         )

#     #     # TODO: speaker information.

#     #     # Skip these - they occur only in the newest transcript format and are
#     #     # equivalent to the debate_info we've already collected.
#     #     elif tag in ("debate.text", "subdebate.text"):
#     #         continue

#     #     # Finally - the thing we actually care about - the paragraphs of text
#     #     # TODO: handle context from the p elements in the newer style transcripts.
#     #     elif tag in ("p", "para"):
#     #         paragraph_text = " ".join(element.itertext()).strip()
#     #         processed.append((context, paragraph_text))
#     #         continue

#     #     # Pass through - the set of parent tags for this particular context that aren't
#     #     # otherwise handled. This is so we can defer processing a bit further down the
#     #     # track as most of these might only need a present/absent flag to indicate
#     #     # important structure.
#     #     else:
#     #         context = dc.replace(
#     #             context, enclosing_tags=context.enclosing_tags | set([tag])
#     #         )

#     #     # Prep children for processing - note we append in reverse order so that the
#     #     # depth first order is preserved.
#     #     children = reversed(element)
#     #     for child in children:
#     #         to_process.append((context, child))

#     # return transcript_key, "sgml", sitting_info, processed


@dc.dataclass
class Sitting:
    """
    A sitting is a single meeting of a single chamber of Federal Parliament.

    Note that a sitting is typically a single calendar day, but can actually spill over
    to the next day (by running through midnight), or can be suspended until the next
    day rather than simply adjourning. That means the nominal date of the sitting and
    the date a particular thing was said may not be the same.

    """

    date: dt.date
    proof: bool
    chamber: str
    parliament: int
    session: int
    period: int

    retrieved_at: dt.datetime
    lastmod: dt.datetime
    transcript_markup_url: str
    transcript_pdf_url: str


@dc.dataclass
class Title:
    """
    The title given to each section of the sitting's business.

    Each appearance of a particular title for a section or subsection gets

    """

    # TODO: come back to these as the natural keys when I have more of this worked out.
    # chamber: str
    # meeting: str
    # date: dt.date

    title_id: int = -1  # add_title will increment and generate a new row when called.

    # The actual hierarchical title lines
    # TODO: check completeness against the html navigation elements?
    # TODO: we could also map this to the HTML nav as a first pass for more fine grained
    # linking?
    title_lines: list[str] = dc.field(default_factory=list)

    # The enclosing elements relevant to tracking title nesting.
    enclosing: list[Element] = dc.field(default_factory=list)

    # If a title is enclosed by these it isn't a procedural title.
    IGNORE_ENCLOSING = {
        "ayes",
        "cognate",
        "cognateinfo",
        "division",
        "division.data",
        "noes",
        "pairs",
        "table",
    }

    # These are the block markers of the procedurally titled entries.
    TAG_TITLE_HANDLERS = {
        "answers.to.questions",
        "debate",
        "debate.sub1",
        "debate.sub2",
        "petition.group",
        "petition.grp",
        "qts",
        "question.block",
        "qwn",
        "rdi",
        "sso",
        "subdeabte.1",
        "subdebate",
        "subdebate.1",
        "subdebate.2",
        "subdebate.3",
        "subdebate.4",
        # "answer",
        # "answer.to.qon",
        # "answer.to.qwn",
        # "business.start",
        # "chamber.xscript",
        # "continue",
        # "debate.info",
        # "debateinfo",
        # "fedchamb.xscript",
        # "hansard",
        # "head",
        # "html",
        # "interject",
        # "interjection",
        # "item",
        # "list",
        # "maincomm.xscript",
        # "meta",
        # "para",
        # "petition",
        # "petition.groupinfo",
        # "petitioninfo",
        # "proctext",
        # "question",
        # "quote",
        # "rdi.item",
        # "speech",
        # "subdebateinfo",
        # "subdebateinfo.1",
    }

    def add_title(self, title_line, enclosing_element):
        """Add a level to the current title."""

        self.title_lines.append(title_line)
        self.enclosing.append(enclosing_element)

        self.title_id += 1

        row = dc.asdict(self)
        del row["enclosing"]

        row["full_title"] = "\n".join(self.title_lines)

        return row

    def pop_closing(self):
        """Pop a title, usually when we've closed a titled section."""

        self.title_lines.pop()
        self.enclosing.pop()

    def reset(self):
        """
        Drop all title elements and open enclosing titles.

        This is typically to handle some interesting nesting of various debate level
        structures that aren't always consistent.

        """
        self.title_lines = []
        self.enclosing = []


@dc.dataclass
class ProceduralUnit:
    """
    The procedural type indicated for the current item.

    Procedural types include: speeches, motions without speeches, petitions, and groups
    of questions, answers + supplementary questions/answers (a single question/answer is
    not a complete unit for this purpose).

    Procedural types are connected to who has the call (who has procedural standing at
    that point in the days business?).

    Typically a unit of 'debate' will have multiple procedural units under it, for
    example multiple speeches under a second reading for a bill.

    """

    unit_id: int
    debate_id: int

    date: dt.date


@dc.dataclass
class TextAtom:
    """
    A readable atomic unit of text from the transcript.

    This is typically a paragraph of text and is therefore dependent on the
    transcriptionist's judgment. Crucially this is small enough to be attributable to a
    single unique speaker, so is often smaller than the large procedural units that
    govern the business of the day (ie, someone may have the call to speak, but can be
    interrupted, so a single notional speech may have multiple speakers).

    """

    sequence_no: int
    debate_id: int

    text: str

    speaking_id: str | None
    speaking_name: str | None
    speaking_assignment: typing.Literal[
        "Given ID", "Typographic Convention", "Previous Speaking"
    ]

    # How much of these actually live here? I can move date, for example, to the
    # debate section???
    date: dt.date
    interjection: bool
    timestamp: str
    has_the_call: bool
    typography: str  # ???? How to handle this, as some of it is clearly important.


class RowExtractor:

    NEEDS_TITLE = {
        "answers.to.questions",
        "debate",
        "debate.sub1",
        "debate.sub2",
        "petition.group",
        "petition.grp",
        "qts",
        "question.block",
        "qwn",
        "rdi",
        "sso",
        "subdeabte.1",
        "subdebate",
        "subdebate.1",
        "subdebate.2",
        "subdebate.3",
        "subdebate.4",
    }

    # If a title is enclosed by these it isn't a procedural title.
    IGNORE_ENCLOSED_TITLES = {
        "ayes",
        # These shouldn't be ignored - they're used to generate long titles
        # about the passage of related groups of legislation...
        # "cognate",
        # "cognateinfo",
        "division",
        "division.data",
        "noes",
        "pairs",
        "table",
    }

    SKIP = {'error'} # Don't do anything with error messages...

    def __init__(self, transcript_key, transcript_markup_type, elements):
        """Extract rows of data from the given linear stream of elements."""
        self.transcript_key = transcript_key
        self.transcript_markup_type = transcript_markup_type
        self.elements = elements

        self.title_rows = []
        self.current_title = Title()

        next_processing = 0

        while next_processing < len(elements):

            element = elements[next_processing]

            next_processing += 1

            if element.tag in self.NEEDS_TITLE:
                self.handle_business_title(element)

            # TODO: keep track of what we're skipping over by doing this.
            if element.tag in self.SKIP:
                next_processing = element.enclosed_sequence_no

    # Hmmmmm, could i have some triggers that activate on closing for things like
    # the .xscript tags? A little lambda that triggers based on a sequence_no being
    # reached?

    # def process_trigger(self, sequence_no):
    #     pass

    # def handle_chamber_xscript(self, element):
    #     pass


    def handle_business_title(self, element):
        """Find the (nested) title for this section of the proceedings."""
        sequence_no = element.sequence_no

        # First update to close out or reset any previous title lines:
        while (
            self.current_title.enclosing
            and sequence_no >= self.current_title.enclosing[-1].enclosed_sequence_no
        ):
            self.current_title.pop_closing()

        found_titles = []

        next_idx = sequence_no + 1
        final_idx = element.enclosed_sequence_no

        while next_idx < final_idx:
            next_elem = self.elements[next_idx]

            # Note there may be more than one title for a relevant section...
            if next_elem.tag == "title":
                title_text = "".join(frag for _, frag in sorted(next_elem.data.items()))
                found_titles.append(title_text)
                next_idx += 1

            elif next_elem.tag in self.IGNORE_ENCLOSED_TITLES | self.NEEDS_TITLE:
                next_idx = next_elem.enclosed_sequence_no

            else:
                next_idx += 1

        # Only generate a new title if we actually found one here - sometimes the transcripts
        # might be missing this info.
        if found_titles:
            new_title_line = " ".join(found_titles)

            # Update the current title with this information.
            title_row = self.current_title.add_title(new_title_line, element)
            self.title_rows.append(title_row)


def extract_transcript_rows(
    transcript_key, transcript_pdf_url, transcript_markup_type, transcript_markup
):
    """Process the transcript into a set of records for insertion into a database."""

    # Create the linearly parsed version.

    # Process the linear version in order, paying attention to the structural
    # transitions implied by elements.

    parser = TranscriptLinearElementsParser(
        transcript_markup_type=transcript_markup_type
    )

    parser.feed(transcript_markup)

    assert not parser.open_elements

    extracted = RowExtractor(transcript_key, transcript_markup_type, parser.elements)

    return extracted


class RowInserter:
    def __init__(self, db):
        """Handles inserting rows into the database, including generating keys."""
        self.db = db

        self.current_sitting_id = 0
        self.current_title_id = 0

    def __call__(self, extracted):
        """Insert rows extracted into the database."""

        self.db.execute(
            "INSERT into sitting(sitting_id, url) values (?, ?)",
            (self.current_sitting_id, extracted.transcript_key),
        )

        new_titles = len(extracted.title_rows)

        self.db.executemany(
            """
            INSERT into title(title_id, sitting_id, full_title)
                values(?, ?, ?)
            """,
            (
                (
                    self.current_title_id + title["title_id"],
                    self.current_sitting_id,
                    title["full_title"],
                )
                for title in extracted.title_rows
            ),
        )

        self.db.executemany(
            """
            INSERT into title_line(title_id, sitting_id, level, line)
                values(?, ?, ?, ?)
            """,
            (
                (
                    self.current_title_id + title["title_id"],
                    self.current_sitting_id,
                    level,
                    line,
                )
                for title in extracted.title_rows
                for level, line in enumerate(title["title_lines"])
            ),
        )

        self.current_sitting_id += 1
        self.current_title_id += new_titles


# The set of known bad transcripts - these are also cases that need further
# investigation
ignore_transcripts = set(
    (
        # The XML transcript is not linked for this date - it ends up processed through
        # the SGML logic which leads to a HTML error page being retrieved...
        "https://parlinfo.aph.gov.au/parlInfo/search/display/display.w3p;query=Id%3A%22chamber%2Fhansards%2F2004-02-10%2F0000%22;src1=sm1",
    )
)


def initialise_database(db: sqlite3.Connection, transcript_rapid_version):
    db.executescript(
        """
            DROP table if exists paragraph;
            DROP table if exists sitting;
            DROP table if exists debate;
            DROP table if exists title;
            DROP table if exists title_line;
            DROP table if exists rapid_meta;

            create table sitting
            (
               sitting_id integer primary key,
               url unique,
               transcript_pdf_url,
               date       datetime,
               chamber    text,
               retrieved_at datetime
            );

            create table debate
            (
               debate_id  integer primary key,
               sitting_id integer references sitting,
               debate_no  integer,
               title,
               unique (sitting_id, debate_no)
            );

            create table title(
                title_id integer primary key,
                sitting_id integer references sitting,
                full_title text
            );

            create table title_line(
                title_id,
                sitting_id,
                level int,
                line text,
                primary key (title_id, level)
            );

            create table paragraph
            (
               para_id integer primary key,
               sitting_id references sitting,
               sequence_number,
               speaker_id,
               debate_id,
               fragment_number,
               fragment_type,
               timestamp text,
               paragraph_text,
               unique (sitting_id, sequence_number)
            );

            CREATE table rapid_meta
            (
               key text primary key,
               value text
            );

            pragma
            journal_mode=WAL;
            """
    )

    db.execute(
        f"""
        insert into rapid_meta (key, value) values
            ('rapid_hansard_version', '{rapid_hansard_version}'),
            ('rapid_hansard_schema_version', '{rapid_hansard_schema_version}'),
            ('transcript_rapid_hansard_version', '{transcript_rapid_version}')
    """
    )


def get_transcript_list(
    db: sqlite3.Connection, skip_format: str | None = None, sample_rate: int = 1
) -> sqlite3.Cursor:
    """
    Fetches a list of transcripts to process.

    skip_format is either 'sgml' or 'xml' if it should be skipped be skipped. Use None
    if all formats should be processed.

    sample_rate is an optional integer greater than or equal to 1 - on average only 1 in
    every sample_rate transcripts will be processed when sample_rate > 1. This is a
    development convenience, is not deterministic and should not be used for full data
    processing.
    """
    conditions = ["retrieved is not null", "transcript_markup is not null"]
    if skip_format == "sgml":
        conditions.append("transcript_markup_type != 'sgml'")
    if skip_format == "xml":
        conditions.append("transcript_markup_type != 'xml'")

    conditions.append("(random() % ?) = 0")

    where_statement = " and ".join(conditions)

    query = f"""
        SELECT
            url,
            transcript_pdf_url,
            transcript_markup_type,
            transcript_markup
        from hansard_transcript
        where {where_statement}
        order by url
        """

    return db.execute(query, [sample_rate])


def run_transcript_processing(db: sqlite3.Connection, transcripts, debug_pool=False):
    if debug_pool:
        # The debug pool uses a single thread pool, so that you can use PDB etc and drop
        # into error states easily. If you use a process pool it's much harder to do
        # that interactively.
        max_tasks = 20
        pool = cf.ThreadPoolExecutor(1)
    else:
        max_tasks = 500
        pool = cf.ProcessPoolExecutor()

    processed = 0
    insert = RowInserter(db)

    def insert_completed(completed_futures):
        nonlocal processed

        for task in completed_futures:
            extracted = task.result()
            insert(extracted)
            processed += 1

        print("Processed: ", processed, end="\r")

    db.execute("begin")

    with pool:
        tasks_in_flight = set()

        for row in transcripts:
            if row[0] in ignore_transcripts:
                continue

            tasks_in_flight.add(pool.submit(extract_transcript_rows, *row))

            if len(tasks_in_flight) > max_tasks:
                completed, tasks_in_flight = cf.wait(
                    tasks_in_flight, return_when=cf.FIRST_COMPLETED
                )

                insert_completed(completed)

        # Don't forget the final batch of in flight tasks...
        insert_completed(cf.as_completed(tasks_in_flight))

        print("Processed: ", processed)

    db.execute("commit")


def get_transcript_rapid_version(db: sqlite3.Connection) -> str | None:
    try:
        version = db.execute(
            "select value from rapid_meta where key = 'rapid_hansard_version'"
        ).fetchone()[0]
    except:
        version = None
    return version


def process_transcripts(
    transcript_db_fn: str | Path,
    processed_db_fn: str | Path,
    skip_format: str | None = None,
    sample_rate: int = 1,
    debug_pool=False,
) -> None:
    transcript_db = sqlite3.connect(transcript_db_fn, isolation_level=None)
    processed_db = sqlite3.connect(processed_db_fn, isolation_level=None)

    transcript_rapid_version = get_transcript_rapid_version(transcript_db)

    initialise_database(processed_db, transcript_rapid_version)

    ## Fetch the list of transcripts to be processed
    transcripts_list = get_transcript_list(
        transcript_db, skip_format=skip_format, sample_rate=sample_rate
    )

    run_transcript_processing(processed_db, transcripts_list, debug_pool=debug_pool)
