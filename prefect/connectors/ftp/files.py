import paramiko
import os
import pandas as pd
from config import Config
from datetime import date
from zipfile import ZipFile
from pathlib import Path
from typing import Any, List, Optional, Tuple

from prefect import get_run_logger
from prefect.blocks.system import Secret


class FTPFiles:

    def __init__(
        self,
        config: Config,
        feed_date: date,
        temp_dir: str,
    ) -> None:
        self._config = config
        self.logger = get_run_logger()
        self.feed_date = feed_date
        self.temp_dir = temp_dir

    def _ftp_connection(self, country: str) -> None: 
        """SFTP Server Connection.

        Args:
            country (str): String for different SFTP creditions (es, int)
        """
        hostname = 'iw-esb-01.prod.douglas-informatik.de'
        # Loading Credentials depending on Country
        if country == "ES":
            username = 'es_int'
            password = Secret.load("ftp-server-passwort-es").get()
        elif country == "IT":
             username = 'it_int'
             password = Secret.load("ftp-server-passwort-it").get()

        SSH_Client = paramiko.SSHClient()
        SSH_Client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        SSH_Client.connect(hostname=hostname,
                           username=username,
                           password=password,
                           look_for_keys=False,
                           timeout=10)

        sftp = SSH_Client.open_sftp()
        self.logger.info(f"Connection to SFTP "+country +" successfully established.")
        return sftp

    def _download_file(self, country: str, temp_dir: Path, start_date: date) -> None:
        """Download files from SFTP Server in temporarily direction.

        Args:
            country (str): String for different SFTP creditions (es, int)
            temp_dir (path): Path object to temporary directory.
            start_date (date): Date to be processed.
        """
        # SFTP Connection
        sftp = self._ftp_connection(country)
        folder = self._config.feed_name
        path = "inbound/" + folder
        process_successfull = False

        try: 
            items=sftp.listdir(path)
        except:
            raise Exception(f"Path " + path + " does not exists. Please check feed_name!")

        for item in items:
            if start_date in item:
                self.logger.info(item)
                file = item
                self.logger.info(path + "/" + file)
                remote_path = path + "/" + file      
                local_path = os.path.join(temp_dir, file)
                sftp.get(remote_path, local_path)
                self.logger.info(f"Successfull download file from " + path + ".")
                process_successfull = True

        #As long as the Talend Job is active, we check the archiv folder as well
        path = "inbound/" + folder +"/archiv" 
        items=sftp.listdir(path)
        for item in items:
            if start_date in item:
                self.logger.info(item)
                file = item
                self.logger.info(path + "/" + file)
                remote_path = path + "/" + file      
                local_path = os.path.join(temp_dir, file)
                sftp.get(remote_path, local_path)
                self.logger.info(f"Successfull download file from " + path + ".")
                self._extract_file(temp_dir, local_path)
                process_successfull = True

        if not process_successfull:
            raise Exception("No file available for " + country.upper() + " with date " + start_date)

    def _extract_file(self, temp_dir: Path, local_path: Path) -> None:
        """Unzip files in temporarily direction.

        Args:
            temp_dir (path): Path object to temporary directory.
            local_path (path): temp_dir + filename
        """
        with ZipFile(local_path, "r") as zip:
            zip.extractall(temp_dir)
            self.logger.info("File is unzipped in temp folder")

    def _relevant_files(self, temp_dir: Path)-> Tuple[list, List[str]]:

        """Create List of all csv files in temporarily direction and create a list of all columns.
        Hint: As all Files from a feed always contain the identical columns, we use the columns of the first file.

        Args:
            temp_dir (path): Path object to temporary directory.
        
        Returns
            csv_files, column_names:(Tuple[list, List[str]]): list of csv filenames and list of columns names
        """
        csv_files = []
        for root,dirs,files in os.walk(temp_dir):
            for file in files:
                if file.endswith(".csv"):
                    csv_files = csv_files + [file]
        self.logger.info(temp_dir/ csv_files[0])
        # Determine column names from csv_file
        df = pd.read_csv(temp_dir/ csv_files[0], nrows=1)
        column_names = df.columns.tolist()
        return csv_files, column_names[0]

    def _get_ftp_files(self) -> None:
        """Download ftp files to temp dir for the relevant countries.
        """
        temp_dir = self.temp_dir
        start_date=self.feed_date.strftime("%Y%m%d")
        if  self._config.relevant_country == "BOTH":
            countries = ["ES", "IT"]
            for country in countries:
                self._download_file(country, temp_dir, start_date)
        else: 
            self._download_file(self._config.relevant_country, temp_dir, start_date)

    def _move_file(self, files: List, temp_dir: Path) -> None:
        """Create Zip File and move it to archiv.

        Args:
            files (List): List of files to be moved.
        """
        for file in files:
            # SFTP Connection
            if 'es' in file:
                sftp = self._ftp_connection('ES')
            elif 'it' in file:
                sftp = self._ftp_connection('IT')
            else:
                self.logger.error('File name is not correct')
            
            folder = self._config.feed_name
            path = "inbound/" + folder + "/archiv"

            # Create a new ZIP file
            zip_file = file.replace('csv', 'zip')
            new_zip_file = os.path.join(temp_dir, zip_file)
            local_path = os.path.join(temp_dir, file)
            with ZipFile(new_zip_file, 'w') as zipf:
            # Add files to the ZIP file, including csv.trg file
                zipf.write(local_path, file )
                zipf.write(local_path + ".trg", file + ".trg")
            #Load zip file to SFTP Server in archiv folder
            sftp.put(new_zip_file, path + "/" + zip_file)

            #Delete files
            path = "inbound/" + folder
            sftp.remove( path + "/" + file)
            sftp.remove( path + "/" + file + ".trg")
            self.logger.info("Moved Files to archiv")
        
        

