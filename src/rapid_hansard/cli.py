import click
from pathlib import Path
import logging
import sqlite3

from rapid_hansard.__init__ import __version__
from rapid_hansard.sources.parlinfo import run_transcript_download, initialise_db, process_transcripts, count_all_transcript_tags
from rapid_hansard.sources.parliamentary_handbook import fetch_all as ph_fetch_all
from rapid_hansard.exports.tabular import export_parquet
from rapid_hansard.exports.original_files import export_transcripts

import datetime as dt


logger = logging.getLogger(__name__)


help_examples = """
Basic usage (in sequence):\n
  rapid_hansard fetch transcripts transcripts.db\n
  rapid_hansard parse transcripts.db rapid_hansard.db\n
  rapid_hansard fetch parliamentary_handbook rapid_hansard.db\n
  rapid_hansard export parquet rapid_hansard.db export_parquet/
  ... (exporting tbd)\n
See https://rapid-cdl.edu.au for more information about the RAPID-CDL project and this software.
"""

@click.group(epilog=(help_examples))
@click.version_option(prog_name="RAPID_Hansard", package_name="rapid_hansard", version=__version__)
@click.option("--debug", is_flag=True, help="Turn on debug logging")
def cli(debug):
    """A utility to enable fetching (downloading), parsing, and exporting Australian Hansard transcript data."""
    log_level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(filename='rapid_hansard.log', encoding='utf-8', level=log_level)


@cli.group(epilog=("Examples:\n\n\b\n"
                   "  rapid_hansard fetch transcripts transcript_files.db\n\n\b\n"
                   "  rapid_hansard fetch parliament_data\n"))
def fetch():
    """
    Commands to download data from the Australian Parliament House website. Data is stored in local database files,
    ready for processing with `rapid-hansard parse`
    """
    pass


@fetch.command(short_help="download Hansard transcripts")
@click.argument('database', type=click.Path(),
                required=False, default="transcripts.db")
@click.option('--full-refresh-sitemap', 'full_refresh_sitemap', is_flag=True)
def transcripts(database: click.Path, full_refresh_sitemap):
    """
    Downloads Hansard transcripts from the Australian Parliament House website. If an existing transcript database is
    provided, this will update and add new transcripts to that database rather than starting the download from scratch.
    If a filename (e.g. transcripts.db) is provided for a database that doesn't already exist, a new one will be created.

    Example: rapid_hansard fetch transcripts transcripts.db

    Note this relies on firefox and geckodriver installed and findable by selenium: if you
    have firefox installed via snap you will need to use the WEBDRIVER_GECKO_DRIVER
    environment variable to point it at the right location.

    WEBDRIVER_GECKO_DRIVER=/snap/bin/geckodriver rapid_hansard fetch transcripts transcripts.db
    """
    database = Path(database)

    if database.exists:
        message = f"Using existing database {click.format_filename(database)}"
    else:
        message = f"Creating new database {click.format_filename(database)}"
    click.echo(message)
    logger.info(message)

    db_connection = sqlite3.connect(database, isolation_level=None)

    initialise_db(db_connection, full_refresh_sitemap)

    run_transcript_download(db_connection)


@fetch.command()
@click.argument('database', type=click.Path(), default="rapid_hansard.db")
def parliament_data(database: Path):
    """
    Fetches data about parliamentarians, parties, and other parliamentary entities from the
    Parliament. To be used with the processed/parsed database, not the transcript database.
    """
    ph_fetch_all(database)


@cli.command()
@click.argument('transcript_db', type=click.Path(exists=True), default="transcripts.db")
@click.argument('parsed_db', type=click.Path(), default="rapid_hansard.db")
@click.option('--skip_format', default=None, type=click.Choice(['xml', 'sgml'], case_sensitive=False),
              help="Use this option to skip processing transcripts in a given format (SGML or XML).")
@click.option('--sample_rate', default=1, type=int,
              help="Process only every 1 in sample_rate transcripts (for development only).")
def parse(transcript_db: Path, parsed_db: Path, skip_format: str|None, sample_rate: int):
    """
    Takes a database of downloaded transcripts, and parses those transcripts into the RAPID-CDL Hansard data model. A
    new database will be created (any existing database at the `parsed_db` file path will be overwritten) for the
    processed transcript data.

    Arguments:\n
        transcript_db: The database that the transcripts have been downloaded into. e.g. transcripts.db\n
        parsed_db: Filename for the database of parsed transcript data. If the database already exists, it will be overwritten. Example: rapid_hansard.db
    """
    process_transcripts(transcript_db, parsed_db, skip_format, sample_rate=sample_rate)


@cli.command()
@click.argument('transcript_db', type=click.Path(exists=True), default="transcripts.db")
@click.argument('tag_count_db', type=click.Path(), default="transcript_tag_summary.db")
def inventory_tags(transcript_db: Path, tag_count_db: Path):
    """
    Inventory the tags used across all collected transcripts.

    This is intended to support the comprehensiveness of transcript processing, and
    may not be very useful on it's own.

    This is also intentionally simple + single threaded, so it may take a while.

    """
    count_all_transcript_tags(transcript_db, tag_count_db)


@cli.group(epilog=("Examples:\n\n\b\n"
                   "  rapid-hansard export parquet rapid_hansard.db --output_folder=rapid_parquet\n\n\b\n"))
def export():
    """
    Commands to export data that has been parsed using `rapid-hansard parse` into a variety of formats.

    """
    pass


@export.command()
@click.argument('parsed_db', type=click.Path(exists=True), default="rapid_hansard.db")
@click.argument('output_folder', type=click.Path(file_okay=False, dir_okay=True, writable=True), default=Path("exports")/"parquet")
def parquet(parsed_db: str, output_folder: str):
    """
    Takes a database of prepared transcripts, and creates a set of parquet files representing the main tables of interest.



    Arguments:\n
        parsed_db: Filename for the database of parsed transcript data. Example: rapid_hansard.db\n
        output_folder: Output folder to hold parquet tables. The folder will be created if it doesn't already exist. Existing files will be overwritten.

    Dependencies:\n

        Requires extra packages: install `rapid_hansard` with the dependency group `export_parquet` to get these:\n

        pip install .[export_parquet]

    """
    export_parquet(parsed_db, output_folder)


@export.command()
@click.argument('transcript_db', type=click.Path(exists=True), default="transcripts.db")
@click.argument('output_folder', type=click.Path(file_okay=False, dir_okay=True, writable=True, exists=False),
                default=Path("exports")/"transcripts")
@click.option("--after", type=click.DateTime(formats=('%Y-%m-%d',)),
              help="Only export transcripts on or after this date (e.g. '1990-01-01')")
@click.option("--before", type=click.DateTime(formats=('%Y-%m-%d',)),
              help="Only export transcripts before this date (e.g. '2000-01-01')")
def transcripts(transcript_db, output_folder, after, before):
    """
    Exports the raw transcript files (the XML and SGML files fetched from ParlInfo) as a structured dataset.

    Exported file structure (in `output_folder`):\n
        Dataset metadata: metadata.json\n
        List of transcripts: transcript_list.csv\n
        Folder: [year] (e.g. 1998)\n
            Folder: [date] (e.g. 1998-05-09)\n
                Transcript file(s): [date]_[chamber]_transcript.[xml|sgml]\n
                Metadata file: [date]_[chamber]_metadata.json
    """
    if before:
        before = dt.datetime.fromisoformat(str(before)).date()

    if after:
        after = dt.datetime.fromisoformat(str(after)).date()

    export_transcripts(transcript_db, Path(output_folder), start_date=after, end_date=before)


@cli.command()
def inspect():
    """Not yet implemented"""
    pass


if __name__ == "__main__":
    cli()
