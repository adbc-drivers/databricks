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

import adbc_driver_manager.dbapi
import pytest
from adbc_drivers_validation import model, utils
from adbc_drivers_validation.tests.query import (
    TestQuery as BaseTestQuery,
)
from adbc_drivers_validation.tests.query import (
    _setup_query,
    generate_tests,
)

from .databricks import DatabricksQuirks, get_quirks


@pytest.fixture(scope="module")
def select_setup_conn(driver, driver_path):
    database = {
        **DatabricksQuirks.setup.database,
        "databricks.catalog": driver.features.current_catalog,
        "databricks.schema": driver.features.current_schema,
    }
    options = {}
    for key, value in database.items():
        if isinstance(value, model.FromEnv):
            value = value.get_or_raise()
        if value is not None:
            options[key] = value
    with adbc_driver_manager.dbapi.connect(
        driver=driver_path, db_kwargs=options, autocommit=True
    ) as conn:
        yield conn


@pytest.fixture(scope="module")
def rt_select_setup(request, driver, query):
    if driver.short_version != "rt" or not query.name.startswith("type/select/"):
        yield
        return

    # Use the regular warehouse for DDL and writes in the RT query's namespace.
    conn = request.getfixturevalue("select_setup_conn")
    try:
        with utils.setup_connection(query, conn):
            _setup_query(driver, conn, query)
        yield
    finally:
        if table := query.metadata().setup.drop:
            with conn.cursor() as cursor:
                driver.try_drop_table(cursor, table_name=table)


class TestQuery(BaseTestQuery):
    @pytest.mark.usefixtures("rt_select_setup")
    def test_query(self, driver, conn, query, query_setup):
        super().test_query(driver, conn, query, query_setup)


def pytest_generate_tests(metafunc) -> None:
    quirks = [get_quirks(metafunc.config.getoption("vendor_version"))]
    return generate_tests(quirks, metafunc)
