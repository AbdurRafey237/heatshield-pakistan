-- Give every table relative column widths based on its content, so long cells wrap in LaTeX.
function Table(tbl)
  local n = #tbl.colspecs
  local lens = {}
  for i = 1, n do lens[i] = 4 end
  local function measure(rows)
    for _, row in ipairs(rows) do
      for i, cell in ipairs(row.cells) do
        if i <= n then
          local len = utf8.len(pandoc.utils.stringify(cell.contents)) or 4
          if len > lens[i] then lens[i] = len end
        end
      end
    end
  end
  measure(tbl.head.rows)
  for _, b in ipairs(tbl.bodies) do measure(b.body) end
  local w, total = {}, 0
  for i = 1, n do w[i] = math.min(lens[i], 70) ^ 0.75; total = total + w[i] end
  for i = 1, n do tbl.colspecs[i] = {tbl.colspecs[i][1], w[i] / total} end
  return tbl
end
