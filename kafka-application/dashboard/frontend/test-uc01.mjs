// Read-only smoke test for the manual UC01 page. Never stop an active consumer.
import {chromium} from "playwright-core"
import assert from "node:assert/strict"
const browser=await chromium.launch({channel:process.env.TEST_BROWSER||"msedge",headless:true})
const page=await browser.newPage()
const errors=[]
page.on("pageerror",error=>errors.push(error.message))
try {
  const port=Number(process.env.DASHBOARD_PORT||18001)
  await page.goto("http://127.0.0.1:"+port+"/ui/#1")
  const toggle=page.getByRole("switch",{name:"Stock View Consumer"})
  await toggle.waitFor()
  await page.getByRole("combobox",{name:"Chọn sản phẩm"}).waitFor()
  await page.getByRole("spinbutton",{name:"Tồn kho mới"}).waitFor()
  assert.equal(await page.getByRole("button",{name:"Demo tự động"}).count(),0)
  await page.reload()
  await toggle.waitFor()
  await page.getByRole("link",{name:/UC03/}).click()
  await page.getByRole("button",{name:"Bắt đầu demo"}).waitFor()
  await page.getByRole("link",{name:/UC01/}).click()
  await toggle.waitFor()
  assert.deepEqual(errors,[])
  console.log("PASS manual UC01, reload and UC03 navigation")
} finally {
  await browser.close()
}
