# This file is part of ts_vms_logger.
#
# Developed for the Vera C. Rubin Observatory Telescope and Site Systems.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

import os
import tempfile
import unittest
from pathlib import Path

import boto3
from moto import mock_aws

from lsst.ts.vms.logger import S3Synchronizer
from lsst.ts.vms.logger.s3_synchronizer import calculate_md5


class S3SynchronizerTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.mock_aws = mock_aws()
        self.mock_aws.start()
        boto3.client("s3").create_bucket(Bucket="test")

    def tearDown(self) -> None:
        self.mock_aws.stop()

    async def test_3s_synchronizer(self) -> None:
        this_script = Path(__file__).resolve()

        synchronizer = S3Synchronizer(this_script.parent, "test", "testing", 0)

        await synchronizer.sync_directory(delete_after_sync=False)

        conn = boto3.client("s3")
        response = conn.head_object(Bucket="test", Key="testing/" + this_script.name)

        assert response["ETag"] == f'"{calculate_md5(this_script)}"'

    def test_prune_directories(self) -> None:
        base_dir = tempfile.mkdtemp()
        dirs = [Path(base_dir, "2026", f"{f:02d}") for f in range(10)]

        for d in dirs:
            os.makedirs(d)
            Path(d, "test").touch()

        synchronizer = S3Synchronizer(base_dir, "test", "testing", 0)
        synchronizer.prune_directories()

        for d in dirs:
            os.remove(Path(d, "test"))

        synchronizer.prune_directories()
        os.rmdir(base_dir)


if __name__ == "__main__":
    unittest.main()
