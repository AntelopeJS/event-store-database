/** What the tests need of a database besides its module. */
export interface TestDatabase {
  /**
   * Whether its module fits a table to its definition: it refuses a column of
   * another type, and drops the indexes it built that no definition names.
   */
  fitsTables: boolean;
  /** Creates the empty test database, on a server of its own unless one is given, and answers its URL. */
  create(): Promise<string>;
  /** Stops the server `create` started. */
  stop(): Promise<void>;
  configOf(url: string): { url: string; database?: string };
  connect(url: string): Promise<void>;
  /** Detaches it, once its index builds are over. */
  disconnect(): Promise<void>;
  /** Waits for the end of the index builds. */
  indexesBuilt(): Promise<void>;
  /**
   * The columns and the usable indexes the server has in a schema. An index that
   * is built again gets another file.
   */
  listingOf(url: string, schema: string): Promise<string[]>;
}

const DATABASES = {
  postgres: async () => (await import("./postgres")).postgres,
  mongodb: async () => (await import("./mongodb")).mongodb,
};

function isDatabase(name: string): name is keyof typeof DATABASES {
  return Object.hasOwn(DATABASES, name);
}

function chosenDatabase(): keyof typeof DATABASES {
  const { EVENT_STORE_TEST_DATABASE: name = "postgres" } = process.env;
  if (isDatabase(name)) return name;
  throw new Error(`No test runs on the database ${name}`);
}

/** The database the tests run on, named like its module. */
export const TEST_DATABASE = chosenDatabase();

export async function testDatabase(): Promise<TestDatabase> {
  return DATABASES[TEST_DATABASE]();
}
