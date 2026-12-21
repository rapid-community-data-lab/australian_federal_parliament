"""
Construct an index of tags and which transcripts they occur in.

This index is used to support investigating and understanding how the markup is used
across the entire set of transcripts.

This script also processes the HTML from parlinfo to count the number of navigation
fragments for comparison with other processing.

"""

import collections
import concurrent.futures as cf
import sqlite3

from html.parser import HTMLParser
from pathlib import Path

import lxml.html


class StartEndTagParser(HTMLParser):
    """
    Investigate validity of tags across all the transcripts.

    This is to:

    1. Infer the structure of the SGML and which tags have implied optional start/ends
    2. Confirm the basic structural validity (or not) of the XML.

    """

    def __init__(self):
        super().__init__()
        self.start_tag_counts = collections.Counter()
        self.end_tag_counts = collections.Counter()
        self.tag_attribute_counts = collections.Counter()

    @property
    def tag_total_counts(self):
        keys = set(self.start_tag_counts) | set(self.end_tag_counts)

        return {
            key: (self.start_tag_counts[key], self.end_tag_counts[key]) for key in keys
        }

    def handle_starttag(self, tag, attrs):
        self.start_tag_counts[tag] += 1

        for key, value in attrs:
            self.tag_attribute_counts[(tag, key, value)] += 1


    def handle_endtag(self, tag):
        self.end_tag_counts[tag] += 1


def count_transcript_tags(transcript_key, transcript_type, transcript_str):
    """
    Count opening and closing tags in each transcript.

    """

    parser = StartEndTagParser()

    parser.feed(transcript_str)

    all_tags = parser.tag_total_counts
    tag_attributes = parser.tag_attribute_counts

    return (
        transcript_key,
        transcript_type,
        all_tags,
        tag_attributes
    )


def insert_tag_attribute_counts(db, transcript_key, transcript_type, tag_attributes):
    """Insert extracted tag counts into the DB."""

    db.executemany(
        """
        INSERT into transcript_tag_attribute values (?, ?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_type, tag, attr, value, count)
            for (tag, attr, value), count in tag_attributes.items()
        ),
    )

def insert_tag_counts(db, transcript_key, transcript_type, tags):
    """Insert extracted tag counts into the DB."""

    db.executemany(
        """
        INSERT into transcript_tag values (?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_type, tag, start_count, end_count)
            for tag, (start_count, end_count) in tags.items()
        ),
    )


def count_parlinfo_nav_items(transcript_key, html_str):
    """
    Count the table of contents items for each day's transcript from the HTML.

    This is used to cross-check that the processing of the SGML/XML transcripts has
    the correct number of structural entities for interpreting the parliamentary
    context.

    """

    parsed = lxml.html.fromstring(html_str)

    nav_hierarchy_items = parsed.xpath("//ul[@id='tocMenu']//li")
    nav_links = parsed.xpath("//ul[@id='tocMenu']//a")

    return transcript_key, len(nav_hierarchy_items), len(nav_links)


def count_all_transcript_tags(
    transcript_db_fn: str | Path,
    processed_db_fn: str | Path,
) -> None:
    transcript_db = sqlite3.connect(transcript_db_fn, isolation_level=None)
    processed_db = sqlite3.connect(processed_db_fn, isolation_level=None)

    processed_db.executescript(
        """
        DROP table if exists transcript_tag;
        DROP table if exists transcript_tag_attribute;
        DROP table if exists transcript_toc;

        CREATE table transcript_tag(
            url,
            transcript_type,
            tag,
            start_count,
            end_count,
            primary key (url, tag)
        );

        CREATE table transcript_tag_attribute(
            url,
            transcript_type,
            tag,
            attr,
            value,
            count,
            primary key (url, tag, attr, value)
        );

        CREATE table transcript_toc(
            url primary key,
            toc_item_count,
            toc_link_count
        );

        pragma journal_mode=WAL;
        """
    )

    to_process = transcript_db.execute(
        """
        SELECT
            url,
            transcript_markup_type,
            html_ref_page,
            transcript_markup
        from hansard_transcript
        where retrieved is not null
            and transcript_markup is not null
        """
    )
    processed_db.execute("begin")

    for i, (url, transcript_type, html, transcript) in enumerate(to_process):
        print(f"Processing transcript {i}", end='\r')

        _, _, tags, tag_attributes = count_transcript_tags(
            url, transcript_type, transcript
        )

        insert_tag_counts(
            processed_db, url, transcript_type, tags
        )

        insert_tag_attribute_counts(
            processed_db, url, transcript_type, tag_attributes
        )

    processed_db.execute("commit")
