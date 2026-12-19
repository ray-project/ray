import { getSafeNextPath } from "./authentication";

describe("getSafeNextPath", () => {
  it("keeps valid relative paths, queries, and hashes", () => {
    expect(getSafeNextPath("?next=%2Fselect_cluster")).toBe("/select_cluster");
    expect(
      getSafeNextPath(
        "?next=%2Fenter_cluster%2Fns%2Frayjob%2Ffoo%3Fa%3D1",
        "#/jobs",
      ),
    ).toBe("/enter_cluster/ns/rayjob/foo?a=1#/jobs");
  });

  it("rejects root and unsafe redirect targets", () => {
    for (const search of [
      "",
      "?next=%2F",
      "?next=https%3A%2F%2Fevil.com",
      "?next=%2F%2Fevil.com",
      "?next=%2F%5Cevil.com",
      "?next=%2F.%2F%2Fevil.com",
      "?next=javascript%3Aalert(1)",
    ]) {
      expect(getSafeNextPath(search, "#/overview")).toBeNull();
    }
  });
});
