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
    3. Find where the SGML optional tag rules need to be applied.

    """

    SGML_SELF_CLOSING = {
        "break",
        "colspec",
        "graphic",
        "spanspec",
        "tab",
    }

    def __init__(self, transcript_markup_type="xml"):
        super().__init__()
        self.transcript_markup_type = transcript_markup_type

        self.start_tag_counts = collections.Counter()
        self.end_tag_counts = collections.Counter()
        self.tag_attribute_counts = collections.Counter()
        self.implicit_tag_violations = collections.Counter()
        self.tag_nesting = collections.Counter()

        self.open_tags = []

    @property
    def tag_total_counts(self):
        keys = set(self.start_tag_counts) | set(self.end_tag_counts)

        return {
            key: (self.start_tag_counts[key], self.end_tag_counts[key]) for key in keys
        }

    def handle_starttag(self, tag, attrs):

        depth = len(self.open_tags)

        for i, open_tag in enumerate(self.open_tags):
            self.tag_nesting[(open_tag, tag, depth - i)] += 1

        self.open_tags.append(tag)

        self.start_tag_counts[tag] += 1

        for key, value in attrs:
            self.tag_attribute_counts[(tag, key, value)] += 1

        # We'll immediately pop the open tag - we want to preserve the counts and that
        # these aren't naturally self closing though.
        if self.transcript_markup_type == "sgml" and tag in self.SGML_SELF_CLOSING:
            self.open_tags.pop()


    def handle_endtag(self, tag):

        # Just mark the end tag as seen
        self.end_tag_counts[tag] += 1

        # Mark end tag violations occuring, but don't generate any extra close tags like
        # we would if we were trying to patch things.
        while 1:

            last_open_tag = self.open_tags.pop()

            # Balanced case, finally we can break.
            if tag == last_open_tag:
                break

            else:
                self.implicit_tag_violations[(last_open_tag, tag)] += 1


def count_transcript_tags(transcript_key, transcript_markup_type, transcript_str):
    """
    Count opening and closing tags in each transcript.

    """

    parser = StartEndTagParser(transcript_markup_type=transcript_markup_type)

    parser.feed(transcript_str)

    if parser.open_tags:
        breakpoint()

    return (
        transcript_key,
        transcript_markup_type,
        parser.tag_total_counts,
        parser.tag_attribute_counts,
        parser.implicit_tag_violations,
        parser.tag_nesting,
    )


def insert_tag_attribute_counts(db, transcript_key, transcript_markup_type, tag_attributes):
    """Insert extracted tag+attribute counts into the DB."""

    db.executemany(
        """
        INSERT into transcript_tag_attribute values (?, ?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_markup_type, tag, attr, value, count)
            for (tag, attr, value), count in tag_attributes.items()
        ),
    )


def insert_tag_counts(db, transcript_key, transcript_markup_type, tags):
    """Insert extracted tag counts into the DB."""

    db.executemany(
        """
        INSERT into transcript_tag values (?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_markup_type, tag, start_count, end_count)
            for tag, (start_count, end_count) in tags.items()
        ),
    )


def insert_implicit_tag_violation_counts(
    db, transcript_key, transcript_markup_type, implicit_tag_violations
):
    """Insert counts of tag combinations where implicit tag closure happens."""

    db.executemany(
        """
        INSERT into implicit_tag_violation values (?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_markup_type, open_tag, close_tag, count)
            for (open_tag, close_tag), count in implicit_tag_violations.items()
        ),
    )


def insert_tag_nesting_counts(
    db, transcript_key, transcript_markup_type, tag_nesting
):
    """Insert extracted tag counts into the DB."""

    db.executemany(
        """
        INSERT into tag_nesting values (?, ?, ?, ?, ?, ?)
        """,
        (
            (transcript_key, transcript_markup_type, open_tag, tag, relative_depth, count)
            for (open_tag, tag, relative_depth), count in tag_nesting.items()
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
        DROP table if exists implicit_tag_violation;
        DROP table if exists tag_nesting;

        CREATE table transcript_tag(
            url,
            transcript_markup_type,
            tag,
            start_count,
            end_count,
            primary key (url, tag)
        );

        CREATE table transcript_tag_attribute(
            url,
            transcript_markup_type,
            tag,
            attr,
            value,
            count,
            primary key (url, tag, attr, value)
        );

        CREATE table implicit_tag_violation(
            url,
            transcript_markup_type,
            open_tag,
            close_tag,
            count,
            primary key (url, open_tag, close_tag)
        );

        CREATE table tag_nesting(
            url,
            transcript_markup_type,
            open_tag,
            tag,
            relative_depth,
            count,
            primary key (url, open_tag, tag, relative_depth)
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

    for i, (url, transcript_markup_type, html, transcript) in enumerate(to_process):
        print(f"Processing transcript {i}", end="\r")

        _, _, tags, tag_attributes, implicit_tag_violations, tag_nesting = count_transcript_tags(
            url, transcript_markup_type, transcript
        )

        insert_tag_counts(processed_db, url, transcript_markup_type, tags)
        insert_tag_attribute_counts(processed_db, url, transcript_markup_type, tag_attributes)
        insert_implicit_tag_violation_counts(
            processed_db, url, transcript_markup_type, implicit_tag_violations
        )
        insert_tag_nesting_counts(processed_db, url, transcript_markup_type, tag_nesting)

    processed_db.execute("commit")
