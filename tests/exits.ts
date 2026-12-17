// Run as a child process by the runners: queries, never calls clear(), and must exit.
import { Index } from "@staticsearch/web";

const index = new Index({ baseUrl: process.argv[2]! });
const results = await index.query({ query: "red cross", limit: 3 }).complete;
console.log(`results: ${results.length}`);
