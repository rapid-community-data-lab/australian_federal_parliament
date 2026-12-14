"""
Process the transcripts into a more tractable computational form.

This process aims to identify text at the most granular transcribed structural unit, the
paragraph, and match it to the procedural context and who is speaking. The transcripts
as transcribed represent the procedural notion of how parliament operates which makes
certain kinds of information difficult to extract.

"""

import collections
import concurrent.futures as cf
import dataclasses as dc
import html
import itertools
import re
import sqlite3
import xml.etree.ElementTree as ET
import logging
from pathlib import Path

from ...metadata.chamber import CHAMBER_NAME_MAP
from rapid_hansard import __version__ as rapid_hansard_version


rapid_hansard_schema_version = "2026-12-03"


logger = logging.getLogger(__name__)


@dc.dataclass
class TranscriptContext:
    """Keeps track of all enclosing context for an element."""

    debate_info: tuple = dc.field(default_factory=tuple)
    enclosing_tags: set = dc.field(default_factory=set)
    enclosed_tags: set = dc.field(default_factory=set)
    # This is needed for the newest transcripts, as some of the info is encoded here
    # implicitly.
    enclosed_classes: set = dc.field(default_factory=set)
    speaker: dict = dc.field(default_factory=dict)
    fragment_number: int = 0
    fragment_type: str = None


@dc.dataclass
class ParagraphDetail:
    """
    Paragraph level details.

    """

    text: str
    speaker: dict = dc.field(default_factory=dict)
    timestamp: str | None = None


def process_debate_info(element):
    """
    Extract information about the current state of the debate from the given element.

    Returns an empty list if this element has no information about the debate.

    """

    info = []

    if element.tag in ("debate"):
        # Note slightly awkward - the standard library etree doesn't support full xpath
        for debateinfo in itertools.chain(
            # debateinfo is standard, there's a couple of instances of debate.info
            element.findall("debateinfo"),
            element.findall("debate.info"),
        ):
            info.append({elem.tag: elem.text for elem in debateinfo})

    elif element.tag in (
        # Standard forms:
        "subdebate.1",
        "subdebate.2",
        "subdebate.3",
        "subdebate.4",
        # Mispellings/potential misuse
        "subdeabte.1",
        "subdebate",
    ):
        for debateinfo in itertools.chain(
            # Standard
            element.findall("subdebateinfo"),
            # Couple of elements only
            element.findall("subdebateinfo.1"),
        ):
            info.append({elem.tag: elem.text for elem in debateinfo})

    return info


def remove_para_markup(paragraph):
    """
    Extract plain text of paragraph, and normalise whitespace/newlines.

    """

    extracted_text = "".join(paragraph.itertext())

    return " ".join(extracted_text.split())


# The set of classes that indicate paragraph text that is not part of the speech itself.
# There are a whole lot of these - the focus is on the major elements/common procedural
# contextual info that is generated and would impact on text/searching.
REMOVE_CLASSES = set(
    [
        "HPS-Electorate",
        "HPS-Electorate1",
        "HPS-GeneralIInterjecting",
        "HPS-GeneralIInterjecting1",
        "HPS-GeneralInterjecting",
        "HPS-MemberAnswer",
        "HPS-MemberAnswer1",
        "HPS-MemberContinuation",
        "HPS-MemberContinuation1",
        "HPS-MemberIInterjecting",
        "HPS-MemberInterjecting",
        "HPS-MemberInterjecting1",
        "HPS-MemberQuestion",
        "HPS-MemberQuestion1",
        "HPS-MemberSpeech",
        "HPS-MemberSpeech1",
        "HPS-MinisterialTitles",
        "HPS-MinisterialTitles1",
        "HPS-Ministry",
        "HPS-OfficeAnswer",
        "HPS-OfficeContinuation",
        "HPS-OfficeContinuation1",
        "HPS-OfficeIInterjecting",
        "HPS-OfficeInterjecting",
        "HPS-OfficeInterjecting1",
        "HPS-OfficeQuestion",
        "HPS-OfficeSpeech",
        "HPS-OfficeSpeech1",
        "HPS-Time",
        "HPS-Time1",
    ]
)


def remove_p_markup(paragraph):
    """
    Extract plain text of p, and normalise whitespace/newlines.

    Accounts for inserted procedural text, which isn't needed for older para tags.

    """

    remove = REMOVE_CLASSES

    to_process = [paragraph]
    include_text = []

    while to_process:
        elem = to_process.pop()

        # procedural/generated text tag, move on.
        if elem.attrib.get("class", "") in remove:
            # but make sure to keep the trailing tail of text, as that's valid.
            if elem.tail:
                include_text.append(elem.tail)

            continue

        include_text.extend((elem.text or "", elem.tail or ""))
        to_process.extend(reversed(elem))

    # Join pieces back together and normalise line breaks from the markup.
    extracted_text = " ".join("".join(include_text).split()).strip()

    # Remove leading leftover brackets and punctuation from the procedural elements
    # above.
    return re.sub(r"^[()—\-: ]*", "", extracted_text)


def process_xml_transcript(transcript_key, transcript_pdf_url, xml_str):
    """
    Extract text units from XML transcripts, with sufficient information about context.
    """

    try:
        root = ET.fromstring(xml_str)
    except ET.ParseError as e:
        logger.exception(
            f"Parsing (XML) error occurred for transcript {transcript_key}"
        )
        raise e

    # Sitting information first - this is the basic information about the date, house,
    # etc. and is the same across all of the elements in this transcript.
    sitting = root.find("session.header")
    sitting_info = {elem.tag: elem.text for elem in sitting}

    # The context holds information from the parent elements - it may be added or
    # extended as processing continues.
    context = TranscriptContext()

    # Note we're using a while loop and a queue to avoid Python limitations with
    # recursion. We still process in depth first order though so we can assign sensible
    # sequence numbers to the output processed items.

    to_process = [(context, root)]
    processed = []
    speaker = {}

    fragment_number = 0
    fragment_type = None

    while to_process:
        context, element = to_process.pop()

        tag = element.tag

        # There's mostly no title associated with these, but they are still distinct
        # procedural units. Notes:
        #   - Questions and answers are usually part of the same fragment
        #   - petitions rarely have embedded speeches - in some cases this will generate
        #     a fragment_number that isn't used.
        #
        # There are also other procedural types that we have yet to cover, like
        # divisions
        if tag in ("speech", "motionnospeech", "petition", "question", "answer"):
            fragment_number += 1
            fragment_type = tag

        # Extract debate info if present.
        new_debate_info = process_debate_info(element)

        if new_debate_info:
            last_speaker = {}

            # Reset speakers when new debate context is started.
            context = dc.replace(
                context,
                debate_info=tuple(
                    itertools.chain(context.debate_info, new_debate_info)
                ),
                speaker={},
            )

        # Speaker information varies quite a bit. In newer transcripts, the talker tag
        # appears only at the start of the speech for the person who has the call - the
        # actual speaker and changes in speakers are marked in the individual p tags
        # inside the talk.text entry and interjections/continuations are only
        # represented in the classes/anchors applied.
        elif tag == "talker":
            speaker = {elem.tag: elem.text for elem in element}
            context = dc.replace(context, speaker=speaker)

        # Skip these (for now) - they occur only in the newest transcript format and are
        # equivalent to the debate_info we've already collected. The only reason to
        # look deeper into this is that for some areas such as bills, the reference IDs
        # of the bills are (now) included in this section but not the debate info.
        elif tag in ("debate.text", "subdebate.text"):
            continue

        # Finally - the thing we actually care about - the paragraphs of text
        elif tag in ("p", "para"):
            # Capture rough details of markup so we can index transcripts for
            # investigation if we see something weird.
            enclosed_tags = set()
            enclosed_classes = set()

            enclosed = element.iter()
            next(enclosed)  # Exclude the root/current tag from enclosed

            for e in enclosed:
                enclosed_tags.add(e.tag)
                if "class" in e.attrib:
                    enclosed_classes.add(e.attrib["class"])

            timestamp = None
            is_leaf = True

            # Handle an edge case: some transcripts have some (vestigial?) para tags
            # at a high level in the tree, that themselves wrap whole speeches and para
            # tags. Without handling these we end up with some giant paragraphs and miss
            # the complete details of the speeches...
            #
            # Query to find transcripts + the first section where this occurs. We also
            # need to exclude paragraphs enclosed in tables, as they are a whole
            # different set of problems to worry about.
            #
            # With the sqlite CLI, try: .mode csv; .header on; .output check.csv
            #
            # with nested_para as (
            #     select sitting_id, debate_id, para_id
            #     from paragraph_enclosing_tag
            #     inner join paragraph using(para_id)
            #     where tag = 'para'
            #         and para_id not in (
            #             select para_id
            #             from paragraph_enclosing_tag
            #             where tag = 'table'
            #         )
            # )
            # select
            #     date,
            #     chamber,
            #     url,
            #     debate.title,
            #     paragraph.paragraph_text
            # from nested_para
            # inner join paragraph using(para_id)
            # inner join sitting using (sitting_id)
            # inner join debate using (debate_id)
            # order by date, chamber;

            if tag == "para" and "para" in enclosed_tags:
                is_leaf = False

            # For new style paragraph tags, look for the speaker ID in the href.
            elif tag == "p":
                paragraph_text = remove_p_markup(element)

                # Reset speaker when we hit an interjection. This is to handle
                # non-specific (general is the word used in the css class)
                # interjections, which aren't attributable to a specific person, but
                # still interrupt the speech. These should always be followed by a
                # continuation or another interjection, so we'll reset this
                # eventually.
                for elem in element.iter():
                    if "Interject" in elem.attrib.get("class", ""):
                        speaker = {}

                    if elem.attrib.get("class", "") in ("HPS-Time", "HPS-Time1"):
                        if elem.text:
                            timestamp = elem.text.strip()

                # Now try to find a real speaker.
                for anchor in element.iter("a"):
                    # Check the type attrib as well, as there are anchors to the chamber
                    # with a href but empty string type.
                    if "href" in anchor.attrib and anchor.attrib.get("type", ""):
                        speaker = {}
                        speaker["name.id"] = anchor.attrib["href"]

            else:
                paragraph_text = remove_para_markup(element)

            if is_leaf:
                para = ParagraphDetail(
                    paragraph_text, timestamp=timestamp, speaker=speaker
                )

                # Always attach the current speaker reference - this means that runs of
                # paragraphs without otherwise attributing the speaker be assigned
                # implicitly to the same speaker.
                context = dc.replace(
                    context,
                    speaker=speaker,
                    fragment_number=fragment_number,
                    fragment_type=fragment_type,
                    enclosed_tags=enclosed_tags,
                    enclosed_classes=enclosed_classes,
                )

                processed.append((context, para))

                # Continue as the leaf nodes are the p/para elements.
                continue

        # Pass through - the set of parent tags for this particular context. This is so
        # we can defer processing a bit further down the track as most of these might
        # only need a present/absent flag to indicate important structure.
        context = dc.replace(
            context, enclosing_tags=context.enclosing_tags | set([tag])
        )

        # Prep children for processing - note we append in reverse order so that the
        # depth first order is preserved.
        children = reversed(element)
        for child in children:
            to_process.append((context, child))

    return transcript_key, transcript_pdf_url, "xml", sitting_info, processed


def insert_processed_xml_transcript_detail(
    processed_db,
    sitting_id,
    debate_id,
    url,
    transcript_pdf_url,
    sitting_info,
    paragraphs,
):
    """
    Insert final processed data into the database.

    """

    # Insert the sitting details.
    processed_db.execute(
        """
        INSERT into sitting(sitting_id, url, transcript_pdf_url, date, chamber)
            values(?, ?, ?, ?, ?)
        """,
        (
            sitting_id,
            url,
            transcript_pdf_url,
            sitting_info["date"],
            CHAMBER_NAME_MAP[sitting_info["chamber"].lower()].name,
        ),
    )

    last_debate_title = None
    next_debate = debate_id + 1
    debate_no = 1

    for sequence_no, (context, para) in enumerate(paragraphs):
        debate_title = "\n".join(c.get("title", "") or "" for c in context.debate_info)

        # Create a new debate sequence whenever the title changes.
        if debate_title is not None and debate_title != last_debate_title:
            processed_db.execute(
                """
                INSERT into debate values(?, ?, ?, ?)

                """,
                (next_debate, sitting_id, debate_no, debate_title),
            )

            debate_id = next_debate
            next_debate += 1
            debate_no += 1

            last_debate_title = debate_title

        speaker_id = para.speaker.get("name.id", None)
        # parliamentary handbook is all uppercase, but transcripts occassionally use
        # lower case, so normalise.
        # Also normalise leading/trailing whitespace while we're at it.
        if speaker_id is not None:
            speaker_id = speaker_id.upper().strip()

        fragment_number = context.fragment_number
        fragment_type = context.fragment_type

        processed_db.execute(
            "INSERT into paragraph values(null, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                sitting_id,
                sequence_no,
                speaker_id,
                debate_id,
                fragment_number,
                fragment_type,
                para.timestamp,
                para.text,
            ),
        )

        para_id = list(processed_db.execute("SELECT last_insert_rowid()"))[0][0]

        processed_db.executemany(
            "INSERT into paragraph_enclosing_tag values(?, ?)",
            ((para_id, tag) for tag in context.enclosing_tags),
        )

        processed_db.executemany(
            "INSERT into paragraph_enclosed_tag values(?, ?)",
            ((para_id, tag) for tag in context.enclosed_tags),
        )

        processed_db.executemany(
            "INSERT into paragraph_enclosed_class values(?, ?)",
            ((para_id, klass) for klass in context.enclosed_classes),
        )

        # speaker_keys |= set(context.speaker.keys())

    return next_debate


remove_tags = (
    "chamber.xscript",
    "debate",
    "debate.sub1",
    "link",
    "meta",
    "para",
    "question",
    "row",
    "emsg",
    "graphic",
    "qwn",
    "talk.start",
    "speech",
    "emphasis",
    "spanspec",
    "proctext",
    "sso",
    "interject",
    "break",
    "colspec",
    "tab",
)

remove_tags = re.compile(
    "|".join(f"</?{tag}.*?>" for tag in remove_tags),
    re.IGNORECASE | re.MULTILINE | re.DOTALL,
)

sgml_entity_replacements = {
    "&half;": "½",
    "&frac34;": "¾",
    "&bull;": "•",
    "&yen;": "¥",
    "&mdash;": "—",
    "&cent;": "¢",
    "&frac23;": "⅔",
    "&hyphen;": "-",
    "&frac13;": "⅓",
    "&dagger;": "†",
    "&pound;": "£",
    "&sup2;": "²",
    "&frac14;": "¼",
    "&rsquo;": "’",
    # It's important this comes last - all other entities need to match first.
    # This only appears unescaped in attributes, particularly ministerial roles.
    "&": "&amp;",
}

entity_detector = re.compile("|".join(sgml_entity_replacements.keys()))


def replace_sgml_entity(match):
    return sgml_entity_replacements[match.group(0)]


def chop_sgml_doctype(sgml_str):
    """
    Chop the SGML doctype and associated elements from the start of the document.

    All SGML transcripts have an opening hansard tag.

    """
    start = "<HANSARD"

    return start + sgml_str.partition(start)[2]


def process_sgml_transcript(transcript_key, transcript_pdf_url, sgml_str):
    """
    Extract text units from SGML transcripts, with sufficient information about context.

    """

    # Chop off the (SGML) doctype declaration.
    remove_doctype = chop_sgml_doctype(sgml_str)
    # Brute force, remove tags we know aren't closed just to see what happens when we
    # parse as if this was XML.
    removed_unclosed_tags = remove_tags.sub("", remove_doctype)
    # Replace remaining entities with unicode equivalents
    transformed = entity_detector.sub(replace_sgml_entity, removed_unclosed_tags)

    try:
        root = ET.fromstring(transformed)
    except ET.ParseError as e:
        logger.exception(
            f"Parsing (SGML) error occurred for transcript {transcript_key}. SKIPPING."
        )

    return transcript_key, transcript_pdf_url, "sgml", None, None

    # # sitting information first - this is the basic information about the date, house,
    # # etc. and is the same across all of the elements in this transcript.
    # sitting = root.find("session.header")
    # sitting_info = {elem.tag: elem.text for elem in sitting}

    # # The context holds information from the parent elements - it may be added or
    # # extended as processing continues.
    # context = TranscriptContext()

    # # Note we're using a while loop and a queue to avoid Python limitations with
    # # recursion. We still process in depth first order though so we can assign sensible
    # # sequence numbers.
    # sequence_no = 0
    # to_process = [(context, root)]
    # processed = []

    # while to_process:

    #     context, element = to_process.pop()

    #     tag = element.tag

    #     # Extract debate info if present.
    #     new_debate_info = process_debate_info(element)

    #     if new_debate_info:
    #         context = dc.replace(
    #             context,
    #             debate_info=tuple(
    #                 itertools.chain(context.debate_info, new_debate_info)
    #             ),
    #         )

    #     # TODO: speaker information.

    #     # Skip these - they occur only in the newest transcript format and are
    #     # equivalent to the debate_info we've already collected.
    #     elif tag in ("debate.text", "subdebate.text"):
    #         continue

    #     # Finally - the thing we actually care about - the paragraphs of text
    #     # TODO: handle context from the p elements in the newer style transcripts.
    #     elif tag in ("p", "para"):
    #         paragraph_text = " ".join(element.itertext()).strip()
    #         processed.append((context, paragraph_text))
    #         continue

    #     # Pass through - the set of parent tags for this particular context that aren't
    #     # otherwise handled. This is so we can defer processing a bit further down the
    #     # track as most of these might only need a present/absent flag to indicate
    #     # important structure.
    #     else:
    #         context = dc.replace(
    #             context, enclosing_tags=context.enclosing_tags | set([tag])
    #         )

    #     # Prep children for processing - note we append in reverse order so that the
    #     # depth first order is preserved.
    #     children = reversed(element)
    #     for child in children:
    #         to_process.append((context, child))

    # return transcript_key, "sgml", sitting_info, processed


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
            DROP table if exists session;
            DROP table if exists sitting;
            DROP table if exists debate;
            DROP table if exists paragraph_enclosing_tag;
            DROP table if exists paragraph_enclosed_tag;
            DROP table if exists paragraph_enclosed_class;
            DROP table if exists rapid_meta;


            create table sitting
            (
               sitting_id integer primary key,
               url unique,
               transcript_pdf_url,
               date       datetime,
               chamber    text
            );

            create table debate
            (
               debate_id  integer primary key,
               sitting_id integer references sitting,
               debate_no  integer,
               title,
               unique (sitting_id, debate_no)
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

            /* These paragraph tables are to support exploration of the (XML) tags and
               (css) class structure - it's unlikely these will be directly usable, but
               they do make it easy to find transcripts with particular
               tags/combinations for closer checking. */
            create table paragraph_enclosing_tag
            (
               para_id references paragraph,
               tag,
               primary key (para_id, tag)
            );

            create table paragraph_enclosed_tag
            (
               para_id references paragraph,
               tag,
               primary key (para_id, tag)
            );

            create table paragraph_enclosed_class
            (
               para_id references paragraph,
               class,
               primary key (para_id, class)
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


def run_transcript_processing(db: sqlite3.Connection, transcripts):
    db.execute("begin")

    with cf.ProcessPoolExecutor() as pool:
        tasks_in_flight = set()

        # We generate sitting_ids and debate_ids sequentially as surrogate keys.
        # Sitting IDs map directly to one transcript - debate ids are more complex.
        sitting_id = 1
        next_debate = 1

        speaker_keys = set()

        for url, transcript_pdf_url, transcript_type, transcript in transcripts:
            if url in ignore_transcripts:
                continue

            if transcript_type == "xml":
                tasks_in_flight.add(
                    pool.submit(
                        process_xml_transcript, url, transcript_pdf_url, transcript
                    )
                )

            elif transcript_type == "sgml":
                tasks_in_flight.add(
                    pool.submit(
                        process_sgml_transcript, url, transcript_pdf_url, transcript
                    )
                )

            if len(tasks_in_flight) > 500:
                completed, tasks_in_flight = cf.wait(
                    tasks_in_flight, return_when=cf.FIRST_COMPLETED
                )

                for task in completed:
                    (
                        url,
                        transcript_pdf_url,
                        transcript_type,
                        sitting_info,
                        paragraphs,
                    ) = task.result()

                    if transcript_type == "xml":
                        next_debate = insert_processed_xml_transcript_detail(
                            db,
                            sitting_id,
                            next_debate,
                            url,
                            transcript_pdf_url,
                            sitting_info,
                            paragraphs,
                        )

                    sitting_id += 1

                print("Completed:", sitting_id)

        for task in cf.as_completed(tasks_in_flight):
            (
                url,
                transcript_pdf_url,
                transcript_type,
                sitting_info,
                paragraphs,
            ) = task.result()
            if transcript_type == "xml":
                next_debate = insert_processed_xml_transcript_detail(
                    db,
                    sitting_id,
                    next_debate,
                    url,
                    transcript_pdf_url,
                    sitting_info,
                    paragraphs,
                )
            sitting_id += 1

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
) -> None:
    transcript_db = sqlite3.connect(transcript_db_fn, isolation_level=None)
    processed_db = sqlite3.connect(processed_db_fn, isolation_level=None)

    transcript_rapid_version = get_transcript_rapid_version(transcript_db)

    initialise_database(processed_db, transcript_rapid_version)

    ## Fetch the list of transcripts to be processed
    transcripts_list = get_transcript_list(
        transcript_db, skip_format=skip_format, sample_rate=sample_rate
    )

    run_transcript_processing(processed_db, transcripts_list)
