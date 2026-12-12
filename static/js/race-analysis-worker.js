import { compactRaceDocument, parseRaceDocument } from './race-analysis-data.js?v=12';

self.onmessage = async ({ data: file }) => {
  try {
    const document = parseRaceDocument(await file.text());
    self.postMessage({ document: compactRaceDocument(document) });
  } catch (error) {
    self.postMessage({ error: `Import impossible : ${error.message}` });
  }
};
