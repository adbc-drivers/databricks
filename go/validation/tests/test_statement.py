# Copyright (c) 2025 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import pytest
from adbc_drivers_validation.tests.statement import (
    TestStatement as BaseTestStatement,
)
from adbc_drivers_validation.tests.statement import (
    generate_tests,
)

from .databricks import get_quirks


class TestStatement(BaseTestStatement):
    @pytest.mark.skipif(
        "config.getoption('vendor_version') == 'rt'",
        reason="Lakehouse RT does not support SQL writes",
    )
    @pytest.mark.requires_features(["statement_bind", "statement_prepare"])
    def test_parameter_null_typed(self, driver, conn, sample_table):
        super().test_parameter_null_typed(driver, conn, sample_table)

    @pytest.mark.skipif(
        "config.getoption('vendor_version') == 'rt'",
        reason="Lakehouse RT does not support SQL writes",
    )
    def test_rows_affected(self, driver, conn):
        super().test_rows_affected(driver, conn)


def pytest_generate_tests(metafunc) -> None:
    quirks = [get_quirks(metafunc.config.getoption("vendor_version"))]
    return generate_tests(quirks, metafunc)
