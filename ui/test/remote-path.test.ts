import { describe, expect, it } from "vitest";
import { displayRemotePath } from "../src/utils/remotePath";

describe("the cloud folder shown in the settings", () => {
  it("reads as the names people gave", () => {
    expect(displayRemotePath("cloudreve://my/Mes%20%C3%A9t%C3%A9s%20%231")).toBe("cloudreve://my/Mes étés #1");
  });
  it("stays as it is when it is not encoded", () => {
    expect(displayRemotePath("cloudreve://my/100% done")).toBe("cloudreve://my/100% done");
  });
});
