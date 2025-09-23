import hashlib
import os
import re
import gzip
import shutil
import tarfile
from datetime import date
from pathlib import Path
from typing import Any, List, Optional, Tuple

from adobe_analytics.config import Config
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import ResourceNotFoundError


from prefect import get_run_logger


class AdobeAnalyticsFeedFile:
    """Represents a superclass with the higher-level functions for handling Adobe
    Analytics data feeds.
    """

    def __init__(
        self, config: Config, file_name: str, md5_digest: Optional[str] = None
    ) -> None:
        self.file_name = file_name
        self.md5_digest = md5_digest
        self._config = config
        self.logger = get_run_logger()

    def download_file(self, download_directory: Path) -> None:
        """Downloads file from Azure Storage container to path of `download_directory`.

        Args:
            download_directory (Path): Local path to download to.
            credentials (DefaultAzureCredential): Azure credentials to access Azure
            Storage container.
        """
        self.logger.debug(f"Starting to download {self.file_name}…")
        blob_service_client = BlobServiceClient(self._config.account_url)

        blob_client = blob_service_client.get_blob_client(
            container=self._config.container_name, blob=self.file_name
        )

        self.file_path = os.path.join(download_directory, self.file_name)

        with open(file=self.file_path, mode="wb") as download_file:
            download_stream = blob_client.download_blob()
            download_file.write(download_stream.readall())

        self._verify_checksum()
        self.logger.info(f"Downloaded {self.file_name} to {self.file_path}.")

    # TODO: Parametrize BOOL
    def _verify_checksum(self):
        """Verifies MD5 checksum of a file.

        Raises:
            AssertionError: Calculated MD5 digest of file does not match with value
            from Manifest
        """
        md5_hash = hashlib.md5()

        with open(self.file_path, "rb") as file:
            for chunk in iter(lambda: file.read(4096), b""):
                md5_hash.update(chunk)

        checksum = md5_hash.hexdigest()
        if checksum == self.md5_digest:
            self.logger.debug(
                (
                    f"Calculated checksum matches MD5 digest from manifest file "
                    f"({checksum})."
                )
            )
        else:
            msg = (
                f"Calculated checksum ({checksum}) does not match MD5 digest from "
                f"manifest file  ({self.md5_digest})."
            )
            self.logger.error(msg)
            raise AssertionError(msg)

    def extract_tarfile(self, target_directory: Path) -> List[str]:
        """Extracts tarfile to its individual members.

        Args:
            target_directory (Path): Local path to extract to.

        Returns:
            List[str]: Name of members of extracted tarfile.
        """
        self.file_path = os.path.join(target_directory, self.file_name)

        extracted_files = []
        with tarfile.open(self.file_path, "r:gz") as tar:
            for member in tar.getmembers():
                tar.extract(member, path=target_directory)
                extracted_files.append(member.name)
                self.logger.debug(
                    f"Extracted file {member.name} to {target_directory}."
                )

        return extracted_files


class ManifestFile(AdobeAnalyticsFeedFile):
    """Represents a Adobe Analytics Data Feed Manifest."""

    def __init__(self, config: Config, feed_date: date) -> None:
        super().__init__(
            config,
            file_name=ManifestFile.get_manifest_filename(config.feed_name, feed_date),
        )
        self.feed_date = feed_date

        self.logger.debug(f"{repr(self)} has been created.")

    def __repr__(self) -> str:
        return (
            f"Manifest('File name: {self.file_name}', "
            f"'Feed date: {self.feed_date}')"
        )

    @staticmethod
    def get_manifest_filename(feed_name: str, feed_date: date) -> str:
        """Computes Manifest filename from Adobe Analytics feed name and date.

        Args:
            feed_name (str): Name of the  Adobe Analytics data feed.
            feed_date (date): Processed date of the  Adobe Analytics data feed.

        Raises:
            Exception: Filename does not match Adobe Analytics Manifest naming
            convention.

        Returns:
            str: Filename of Adobe Analytics Manifest.
        """
        filename = f"{feed_name}_{feed_date.strftime('%Y-%m-%d')}.txt"
        pattern = r"\S+_\d+-\d+-\d+.txt"

        if bool(re.fullmatch(pattern, filename)):
            return filename
        else:
            raise Exception(
                f"File {filename} does not match regular expression ({pattern})."
            )

    def process(self) -> Tuple[Optional["LookupFile"], Optional[List["DataFile"]]]:
        """Creates Lookup- and DataFile(s) from ManifestFile contents.

        Returns:
            Tuple[&quot;LookupFile&quot;, List[&quot;DataFile&quot;]]: File contents of Manifest.
        """
        self._get_blob_content()

        if self._blob_content:
            self._get_manifest_details()
            lookup_file = self.get_lookup_file()
            data_files = self.get_data_files()
            return (lookup_file, data_files)
        else:
            return (None, None)

    def _get_blob_content(self) -> None:
        """Downloads Adobe Analytics Manifest from Azure Storage container as `bytes`."""
        blob_service_client = BlobServiceClient(self._config.account_url)

        try:
            blob_client = blob_service_client.get_blob_client(
                container=self._config.container_name, blob=self.file_name
            )
            blob_data = blob_client.download_blob()
            self._blob_content = blob_data.readall().decode("utf-8")
        except ResourceNotFoundError as e:
            self.logger.error(
                f"The requested file {self.file_name} was not found in ADLS [{e}]."
            )
            self._blob_content = None

    def _get_manifest_details(self) -> None:
        """Parses Adobe Analytics Manifest details from downloaded file content.

        Raises:
            Exception: Manifest pattern is found too often.
        """
        manifest_details_pattern = re.compile(
            r"Datafeed-Manifest-Version: (.+?)\nLookup-Files: (.+?)\nData-Files: (.+?)\nTotal-Records: (.+?)",
            re.DOTALL,
        )

        manifest_details_match = manifest_details_pattern.findall(self._blob_content)

        # Not sure if that's actually a possibility that more than one occurence can be
        # found.
        if len(manifest_details_match) == 1:
            self.manifest_version = manifest_details_match[0][0]
            self.count_lookup_files = manifest_details_match[0][1]
            self.count_data_files = manifest_details_match[0][2]
            self.count_total_records = manifest_details_match[0][3]

            self.logger.info(
                (
                    f"Downloaded manifest file {self.file_name}. "
                    f"(Manifest Version: {self.manifest_version}, "
                    f"Lookup-Files: {self.count_lookup_files}, "
                    f"Data-Files: {self.count_data_files}, "
                    f"Total Records: {self.count_total_records})"
                )
            )
        else:
            msg = (
                f"Found too many manifest details "
                f"({len(manifest_details_match)}). Please check manifest with "
                f"file name {self.file_name} manually."
            )
            self.logger.error(msg)
            raise Exception(msg)

    def get_data_files(self) -> List["DataFile"]:
        """Parses individual DataFile(s) from Adobe Analytics Manifest file content and
        creates DataFile instances.

        Raises:
            Exception: Manifest is not found. Needs to be downloaded first.

        Returns:
            List[DataFile]: List of DataFile instances
        """
        if self._blob_content:
            data_files_pattern = re.compile(
                r"Data-File: (.+?)\nMD5-Digest: (.+?)\nFile-Size: (.+?)\nRecord-Count: (.+?)",
                re.DOTALL,
            )

            data_files_matches = data_files_pattern.findall(self._blob_content)

            data_files = []
            for match in data_files_matches:
                data_file = DataFile.from_match(self._config, match)
                data_files.append(data_file)

            if self._config.debug_mode:
                # When debug mode is activated only two DataFiles of a Manifest will be
                # processed to save runtime.
                self.logger.info(
                    "[🚨 DEBUG MODE] Processing only limited set of data files."
                )
                return [data_files[0], data_files[1]]
            else:
                self.logger.info(
                    f"Found {len(data_files)} DataFiles(s) for manifest {self.file_name}."
                )
                return data_files
        else:
            msg = "Could not find manifest. Manifest file needs to be downloaded."
            self.logger.error(msg)
            raise Exception(msg)

    def get_lookup_file(self) -> "LookupFile":
        """Parses LookupFile from Adobe Analytics Manifest file content and creates
        LookUp instance.

        Raises:
            Exception: More than one LookUp file is found.
            Exception: Manifest is not found. Needs to be downloaded first.

        Returns:
            LookupFile: LookUp instance.
        """
        if self._blob_content:
            lookup_file_pattern = re.compile(
                r"Lookup-File: (.+?)\nMD5-Digest: (.+?)\nFile-Size: (.+?)\n",
                re.DOTALL,
            )

            lookup_file_match = lookup_file_pattern.findall(self._blob_content)

            # Not sure if that's actually a possibility that more than one occurence can
            # be found.
            if len(lookup_file_match) > 1:
                msg = (
                    f"Found too much lookup files ({len(lookup_file_match)}) for "
                    f"manifest {self.file_name}."
                )
                self.logger.error(msg)
                raise Exception(msg)
            else:
                return LookupFile.from_match(self._config, lookup_file_match[0])
        else:
            msg = "Could not find manifest. Manifest file needs to be downloaded."
            self.logger.error(msg)
            raise Exception(msg)


class DataFile(AdobeAnalyticsFeedFile):
    """Represents an individual Adobe Analytics Data-File."""

    combined_file_name: str = ""

    def __init__(
        self,
        config: Config,
        file_name: str,
        md5_digest: str,
        file_size: int,
        record_count: int,
    ) -> None:
        super().__init__(config, file_name, md5_digest)
        self.file_size = file_size
        self.record_count = record_count
        self.table_name = f"{config.table_name}_raw_data".upper()

        self.logger.debug(f"{repr(self)} has been created.")

    @classmethod
    def from_match(cls, config: Config, match: list[Any]) -> "DataFile":
        """Alternative constructor to create DataFile instance from parsed content in
        Adobe Analytics Manifest file.

        Args:
            config (Config): Adobe Analytics feed extraction configuration.
            match (list[Any]): Individual occurence (match) of Data-File in Adobe
            Analytics Manifest

        Returns:
            DataFile: DataFile instance
        """
        cls.combined_file_name = match[0][3:]

        return cls(
            config=config,
            file_name=match[0],
            md5_digest=match[1],
            file_size=match[2],
            record_count=match[3],
        )

    def __repr__(self) -> str:
        return (
            f"DataFile('Name: {self.file_name}', 'MD5-Digest {self.md5_digest}', "
            f"'Size: {self.file_size}', 'Records: {self.record_count})"
        )

    def get_column_header_from_supporting_files(
        self,
        supporting_files: List["SupportingFile"],
    ) -> None:
        """Adds column headers from `column_headers.tsv` as attribute of DataFile
        instance.

        The actual TSV file with Adobe Analytics event-level raw data does not
        contain column headers. Column headers are provided in a seperated Lookup
        file named `column_headers.tsv`.

        Args:
            supporting_files (List[&quot;SupportingFile&quot;]): List of extracted
            Lookup files.
        """
        for supporting_file in supporting_files:
            if supporting_file.file_name == "column_headers.tsv":
                self.column_headers = supporting_file.column_headers

    def add_column_headers_to_file(
        self, supporting_files: List["SupportingFile"]
    ) -> None:
        """Adds column headers from `column_headers.tsv` to beginning of DataFile
        content.

        The actual TSV file with Adobe Analytics event-level raw data does not
        contain column headers. Column headers are provided in a seperated Lookup
        file named `column_headers.tsv`.

        Args:
            supporting_files (List[&quot;SupportingFile&quot;]): All supporting files.
        """
        column_headers_file_path = [
            supporting_file.file_path
            for supporting_file in supporting_files
            if supporting_file.file_name == "column_headers.tsv"
        ][0]

        column_headers_file_name = column_headers_file_path.name + ".gz"
        zipped_column_headers_file_path = column_headers_file_path.with_name(
            column_headers_file_name
        )

        with open(column_headers_file_path, "rb") as f_in:
            with gzip.open(zipped_column_headers_file_path, "wb") as f_out:
                shutil.copyfileobj(f_in, f_out)

        file_paths = [zipped_column_headers_file_path]
        file_paths.extend([Path(self.file_path)])

        data_file_path_object = Path(self.file_path)
        dest_file_path = data_file_path_object.with_name(
            "temp_" + data_file_path_object.stem + data_file_path_object.suffix
        )

        with open(dest_file_path, "wb") as dest_file:
            for file in file_paths:
                with open(file, "rb") as source_file:
                    shutil.copyfileobj(source_file, dest_file, length=16 * 2**20)

        data_file_path_object.unlink()
        dest_file_path.rename(data_file_path_object)


class LookupFile(AdobeAnalyticsFeedFile):
    """Represents an individual Adobe Analytics Lookup-File."""

    def __init__(
        self, config: Config, file_name: str, md5_digest: str, file_size: int
    ) -> None:
        super().__init__(config, file_name, md5_digest)
        self.file_size = file_size
        self.table_name = f"{config.table_name}_raw_data".upper()

        self.logger.debug(f"{repr(self)} has been created.")

    @classmethod
    def from_match(cls, config: Config, match: Any) -> "LookupFile":
        """Alternative constructor to create LookupFile instance from parsed content in
        Adobe Analytics Manifest file.

        Args:
            config (Config): Adobe Analytics feed extraction configuration.
            match (list[Any]): Individual occurence (match) of Lookup-File in Adobe
            Analytics Manifest

        Returns:
            LookupFile: LookupFile instance
        """
        return cls(
            config=config, file_name=match[0], md5_digest=match[1], file_size=match[2]
        )

    def __repr__(self) -> str:
        return (
            f"LookupFile('Name: {self.file_name}', 'MD5-Digest {self.md5_digest}', "
            f"'Size: {self.file_size}')"
        )

    def process(self, temporary_directory: Path) -> List[str]:
        """Downloads and extracts Adobe Analytics Lookup-File.

        Args:
            temporary_directory (Path): _description_
            credentials (DefaultAzureCredential): _description_

        Returns:
            List[str]: Filenames of individual Lookup-Files
        """
        self.download_file(temporary_directory)
        extracted_files = self.extract_tarfile(target_directory=temporary_directory)
        return extracted_files


class SupportingFile(AdobeAnalyticsFeedFile):
    """Represents an individual member of the extracted Lookup-File, e.g.
    `column_headers.tsv`
    """

    def __init__(
        self,
        config: Config,
        file_name: str,
        file_directory: Path,
        md5_digest: str | None = None,
    ) -> None:
        super().__init__(config, file_name, md5_digest)
        self.file_directory = file_directory
        self.file_path: Path = self.file_directory / file_name
        self.file_name_without_extension = self.file_name.split(".")[0]
        self.table_name = (
            f"{config.table_name}_{self.file_name_without_extension}".upper()
        )

        self.add_column_headers()
        self.logger.debug(f"{repr(self)} has been created.")

    @classmethod
    def from_filename(
        cls, filename: str, file_directory: Path, config: Config
    ) -> "SupportingFile":
        """Alternative constructor to create SupportingFile instance from extracted
        members in compressed Adobe Analytics Lookup-File.

        Args:
            filename (str): Filename.
            file_directory (Path): Path to SupportingFile object
            config (Config): Adobe Analytics feed extraction configuration.

        Returns:
            SupportingFile: SupportingFile instance
        """
        return cls(config, filename, file_directory)

    def __repr__(self) -> str:
        return f"SupportingFile('Name: {self.file_name}')"

    @property
    def column_headers(self) -> str:
        """Computes column headers for individual SupportingFiles.

        Returns:
            str: Column headers of fie.
        """
        # `referrer_type` is the only file that has a description column in addition to
        # the ID and the value itself.
        if self.file_name == "referrer_type.tsv":
            column_headers = "\t".join(
                ["id", "description", self.file_name_without_extension]
            )
            self.logger.debug(f"Column headers for {self.file_name}: {column_headers}")
            return column_headers

        # The column headers of the Data-File(s) are listed in a single line.
        elif self.file_name == "column_headers.tsv":
            with open(self.file_path, "r") as header_file:
                column_headers = header_file.readline().strip()
                self.logger.debug(
                    f"Column headers for {self.file_name}: {column_headers}"
                )
                return column_headers

        # All other SupportingFiles always contain only two columns. An ID and a value.
        else:
            column_headers = "\t".join(["id", self.file_name_without_extension])
            self.logger.debug(f"Column headers for {self.file_name}: {column_headers}")
            return column_headers

    def add_column_headers(self):
        if not self.file_name == "column_headers.tsv":
            temp_file_path = f"{self.file_path.parent}/{self.file_path.stem}-tmp{self.file_path.suffix}"

            with open(self.file_path, "rt", encoding="ISO-8859-1") as datafile, open(
                temp_file_path, "wt"
            ) as temp_file:
                temp_file.write(self.column_headers + "\n")

                for line in datafile:
                    temp_file.write(line)

            shutil.move(temp_file_path, self.file_path)
            self.logger.debug(f"Added column headers to file {self.file_path}.")
