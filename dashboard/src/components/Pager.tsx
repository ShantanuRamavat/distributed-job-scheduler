export function Pager({ page, totalPages, onPage }: { page: number; totalPages: number; onPage: (p: number) => void }) {
  if (totalPages <= 1) return null
  return (
    <div className="pager">
      <button disabled={page === 0} onClick={() => onPage(page - 1)}>
        ← Prev
      </button>
      <span className="small muted">
        Page {page + 1} of {totalPages}
      </span>
      <button disabled={page + 1 >= totalPages} onClick={() => onPage(page + 1)}>
        Next →
      </button>
    </div>
  )
}
