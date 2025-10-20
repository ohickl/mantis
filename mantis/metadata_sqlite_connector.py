try:
    from mantis.utils import *
except:
    from utils import *


class Metadata_SQLITE_Connector():
    def __init__(self, metadata_file):
        self.metadata_file_tsv = metadata_file
        self.db_file = metadata_file.replace('.tsv', '') + '.db'
        if not file_exists(self.metadata_file_tsv):
            print(f'Metadata file missing: {metadata_file}')
            return
        self.insert_step = 5000
        self.info_splitter = '##'
        if not file_exists(self.db_file):
            print('Creating SQL database', self.db_file)
            self.create_sql_table()
        self.start_sqlite_cursor()

    def start_sqlite_cursor(self):
        self.sqlite_connection = sqlite3.connect(self.db_file)
        self.cursor = self.sqlite_connection.cursor()
        self.get_db_headers()

    def commit_and_close_sqlite_cursor(self):
        self.sqlite_connection.commit()
        self.sqlite_connection.close()

    def close_sql_connection(self):
        try:
            self.sqlite_connection.close()
        except:
            return

    def check_all_tables(self):
        self.cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        all_tables = self.cursor.fetchall()
        print(all_tables)

    def convert_row_to_sql(self, ref, row_info):
        res = [ref]
        for db in self.db_headers:
            if db in row_info:
                res.append(self.info_splitter.join(row_info[db]))
            else:
                res.append(None)
        return res

    def generate_insert_command(self):
        headers_str = ', '.join(self.db_headers)
        headers_str = f'(REF, {headers_str})'.upper()
        n_values = ['?' for i in range(len(self.db_headers) + 1)]
        n_values_str = ', '.join(n_values)
        n_values_str = f'({n_values_str})'
        insert_command = f'INSERT INTO METADATA {headers_str} values {n_values_str}'
        return insert_command

    def generate_fetch_command(self, ref_id):
        headers_str = ', '.join(self.db_headers)
        headers_str = f'REF, {headers_str}'.upper()
        fetch_command = f'SELECT {headers_str} FROM METADATA WHERE REF="{ref_id}"'
        return fetch_command

    def yield_metadata(self):
        # --- Start of inserted debugging block ---
        print(f"DEBUG: Reading and yielding data from {self.metadata_file_tsv}")
        # --- End of inserted debugging block ---
        with open(self.metadata_file_tsv, 'r') as file:
            for line in file:
                row_info = {}
                line = line.strip('\n')
                if line:
                    line = line.split('\t')
                    current_ref = line[0]
                    if '|' in line:  line.remove('|')
                    annotations = line[1:]
                    for link in annotations:
                        if link:
                            temp_link = link.split(':')
                            link_type = temp_link[0]
                            link_text = ':'.join(temp_link[1:])
                            link_text = link_text.strip()
                            if link_type not in row_info: row_info[link_type] = set()
                            row_info[link_type].add(link_text)
                            if link_type == 'description' and link_text == 'NA':
                                link_text = None
                            if link_text and link_type == 'description':
                                get_common_links_metadata(link_text, res=row_info)
                    yield self.convert_row_to_sql(current_ref, row_info)

    def get_db_headers(self):
        res = set()
        try:
            schema_command = f'PRAGMA table_info(METADATA);'
            res_fetch = self.cursor.execute(schema_command).fetchall()
            res_fetch.pop(0)
            for line in res_fetch:
                link_type = line[1]
                res.add(link_type)
        except:
            with open(self.metadata_file_tsv, 'r') as file:
                for line in file:
                    line = line.strip('\n')
                    line = line.split('\t')
                    annotations = line[2:]
                    for link in annotations:
                        if link:
                            temp_link = link.split(':')
                            link_type = temp_link[0]
                            res.add(link_type)
        self.db_headers = sorted(list(res))

    def create_sql_table(self):
        self.get_db_headers()
        # --- Start of inserted debugging block ---
        print(f"DEBUG: Using database headers for table creation: {self.db_headers}")
        # --- End of inserted debugging block ---
        if os.path.exists(self.db_file):
            os.remove(self.db_file)
        self.start_sqlite_cursor()

        create_table_command = f'CREATE TABLE METADATA (REF TEXT, '
        for header in self.db_headers:
            create_table_command += f'{header.upper()} TEXT, '
        create_table_command = create_table_command.rstrip(', ')
        create_table_command += ')'
        self.cursor.execute(create_table_command)
        self.sqlite_connection.commit()
        # --- Start of inserted debugging block ---
        print("DEBUG: 'METADATA' table created successfully.")
        # --- End of inserted debugging block ---
        create_index_command = f'CREATE INDEX REF_IDX ON METADATA (REF)'
        self.cursor.execute(create_index_command)
        # --- Start of inserted debugging block ---
        print("DEBUG: Index on 'REF' column created successfully.")
        # --- End of inserted debugging block ---

        self.store_metadata()

        self.commit_and_close_sqlite_cursor()

    def generate_inserts(self, metadata_yielder):
        step = self.insert_step
        temp = []
        for i in metadata_yielder:
            temp.append(i)
            if len(temp) >= step:
                yield temp
                temp = []
        yield temp

    def store_metadata(self):
        # --- Start of inserted debugging block ---
        print("DEBUG: Starting store_metadata function.")
        total_rows_inserted = 0
        chunk_count = 0
        # --- End of inserted debugging block ---
        insert_command = self.generate_insert_command()
        metadata_yielder = self.yield_metadata()
        if metadata_yielder:
            generator_insert = self.generate_inserts(metadata_yielder)
            for table_chunk in generator_insert:
                if table_chunk:
                    # --- Start of inserted debugging block ---
                    num_rows = len(table_chunk)
                    chunk_count += 1
                    print(f"DEBUG: Preparing to insert chunk {chunk_count} with {num_rows} rows.")
                    total_rows_inserted += num_rows
                    # --- End of inserted debugging block ---
                    self.cursor.executemany(insert_command, table_chunk)
            self.sqlite_connection.commit()
            # --- Start of inserted debugging block ---
            print(f"DEBUG: Finished storing metadata. Total chunks processed: {chunk_count}, Total rows inserted: {total_rows_inserted}.")
            # --- End of inserted debugging block ---

    def convert_sql_to_dict(self, sql_result):
        if not sql_result:
            return {}
        sql_result = sql_result[1:]
        res = {}
        for i in range(len(self.db_headers)):
            db = self.db_headers[i].lower()
            db_res = sql_result[i]
            if db_res:
                db_res = db_res.split(self.info_splitter)
                if db not in res: res[db] = set()
                res[db].update(db_res)
        return res

    def fetch_metadata(self, ref_id):
        if not file_exists(self.db_file):
            return {}
        fetch_command = self.generate_fetch_command(ref_id)
        try:
            res_fetch = self.cursor.execute(fetch_command).fetchone()
            
            # --- Start of inserted debugging block ---
            if res_fetch is None:
                print(f'INFO: MANTIS_SETUP: Failed retrieving {ref_id} in {self.db_file}')
                # Detailed hit info
                print(f"  - Query Key Details: '{ref_id}' (length: {len(ref_id)}, bytes: {ref_id.encode('utf-8')})")
                
                # Head of DB entries for comparison
                try:
                    head_command = "SELECT REF FROM METADATA LIMIT 5;"
                    head_results = self.cursor.execute(head_command).fetchall()
                    print("  - First 5 keys in the database for comparison:")
                    for row in head_results:
                        key = row[0]
                        print(f"    - DB Key: '{key}' (length: {len(key)}, bytes: {key.encode('utf-8')})")
                except Exception as db_e:
                    print(f"  - Could not retrieve sample keys from database. Error: {db_e}")
                return {}
            # --- End of inserted debugging block ---

            res = self.convert_sql_to_dict(res_fetch)
            return res
        except:
            print(f'Failed retrieving {ref_id} in {self.db_file}')
            return {}

    def test_database(self):
        res = set()
        if not file_exists(self.metadata_file_tsv): return res
        with open(self.metadata_file_tsv) as file:
            for line in file:
                ref = line.split('\t')[0]
                try:
                    ref_info = self.fetch_metadata(ref)
                    if not ref_info: # Check if the fetch returned an empty dict
                        res.add(ref)
                except:
                    print(f'Failed retrieving {ref} in {self.db_file}')
                    res.add(ref)
        return res


if __name__ == '__main__':
    import time

    # metadata_connector = Metadata_SQLITE_Connector('/media/HDD/data/mantis_references/tcdb/metadata.tsv')
    metadata_connector = Metadata_SQLITE_Connector('/media/HDD/data/mantis_references/tcdb/metadata.tsv')

    metadata_connector.test_database()
    start = time.time()
    for i in range(10000):
        res = metadata_connector.fetch_metadata('P0A2U6')
    print(time.time() - start)

